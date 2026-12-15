# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Garmin Bronze fetch (surf sessions)
# MAGIC
# MAGIC Pulls activities from Garmin's self-serve Personal API, downloads each
# MAGIC activity's FIT file, parses its `session` message (including the
# MAGIC undocumented feel/RPE fields 192/193 CLAUDE.md's Surf phase depends on), and
# MAGIC lands the result as raw NDJSON into a Unity Catalog Volume landing zone —
# MAGIC the DLT pipeline (`pipelines/garmin_dlt_ingestion.py`) picks these up via
# MAGIC Auto Loader and upserts them into the final `activity` Bronze table. This
# MAGIC notebook never writes to that table itself; DLT owns it exclusively.
# MAGIC
# MAGIC Unlike Whoop's fetch notebook, this does a **full re-pull of the whole
# MAGIC activity list on every run**, not an incremental pull from a saved cursor.
# MAGIC Deliberate for now: session volume is tiny (5-10 total as of 2026-12),
# MAGIC Garmin's list/detail response doesn't have a confirmed field name to cursor
# MAGIC on (unlike Whoop's well-documented API), and `apply_changes` downstream
# MAGIC makes re-landing the same activity every run harmless. Revisit with a real
# MAGIC `ingestion_state`-style cursor (same pattern as `01_whoop_fetch_bronze.py`)
# MAGIC once session volume grows enough that re-fetching/re-parsing everything
# MAGIC every run becomes wasteful or risks the API's rate limit.
# MAGIC
# MAGIC Requires, in secret scope `bryan_whoop_analytics`: `garmin_api_key` (the
# MAGIC Personal API key from `connect.garmin.com/app/settings/personalApiToken`,
# MAGIC reused from the repo's root `.env` where it was first generated — see
# MAGIC IMPLEMENTATION.md Phase 9 step 1). Unlike Whoop, there's no refresh token
# MAGIC to rotate/persist: the API key is a static long-lived credential, and the
# MAGIC 24h-lifetime access token it exchanges for is simply re-requested every run.
# MAGIC That token exchange returns the token as **raw plain-text JWT**, not JSON
# MAGIC (confirmed empirically — undocumented by Garmin).
# MAGIC
# MAGIC Field-name caveat: Garmin's activity list/detail JSON shapes were only
# MAGIC confirmed via a throwaway exploration script against live data (see
# MAGIC IMPLEMENTATION.md Phase 9 step 1), not from official docs, so this notebook
# MAGIC lands the raw list entry and detail payload as-is without assuming specific
# MAGIC nested field names beyond `activityId` (confirmed present on both). Resolve
# MAGIC any other field's exact path against a real landed row before building
# MAGIC Silver, the same discipline `whoop_dlt_silver.py` already documents for
# MAGIC Whoop's payloads.

# COMMAND ----------

# MAGIC %pip install fitparse
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

from __future__ import annotations

import asyncio
import io
import json
import os
import zipfile
from datetime import datetime, timezone
from typing import Any

import httpx
import fitparse
from pydantic import BaseModel

# COMMAND ----------

SECRET_SCOPE = "bryan_whoop_analytics"
BRONZE_SCHEMA = "bootcamp_students.bryan_garmin_bronze"
LANDING_VOLUME_PATH = "/Volumes/bootcamp_students/bryan_garmin_bronze/landing"
API_BASE_URL = "https://personal.connectapi.garmin.com"
TOKEN_URL = f"{API_BASE_URL}/personalapitoken-service/personal-api/personal-api-key/token"
ACTIVITY_LIST_PATH = "/activitylist-service/activities/search/activities"
ACTIVITY_DETAIL_PATH = "/activity-service/activity/{activity_id}"
ACTIVITY_DOWNLOAD_PATH = "/download-service/files/activity/{activity_id}"
PULL_PAGE_LIMIT = 20
MAX_RETRIES_PER_REQUEST = 5
BASE_RETRY_DELAY_SECONDS = 2.0
INTER_REQUEST_DELAY_SECONDS = 0.3
FEEL_FIELD_NAME = "field_192"
RPE_FIELD_NAME = "field_193"

# COMMAND ----------

dbutils.widgets.text("databricks_job_id", "manual")
dbutils.widgets.text("databricks_run_id", "manual")

# COMMAND ----------


class ActivityLanding(BaseModel):
    activity_id: str
    list_entry: dict[str, Any]
    detail: dict[str, Any]
    fit_session_fields: dict[str, Any]
    fit_feel_rpe_captured: bool

# COMMAND ----------


def ensure_state_tables() -> None:
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {BRONZE_SCHEMA}.run_metadata (
            job_id STRING,
            run_id STRING,
            started_at TIMESTAMP,
            finished_at TIMESTAMP,
            status STRING,
            error_message STRING,
            activity_count INT
        ) USING DELTA
    """)

# COMMAND ----------


def load_api_key() -> str:
    return dbutils.secrets.get(scope=SECRET_SCOPE, key="garmin_api_key")


async def fetch_access_token(api_key: str) -> str:
    async with httpx.AsyncClient(timeout=20) as client:
        response = await client.post(TOKEN_URL, headers={"Authorization": f"ApiKey {api_key}"})
    response.raise_for_status()
    # Garmin returns the access token as raw plain-text JWT, not a JSON body.
    return response.text.strip()

# COMMAND ----------


async def request_with_retry(client: httpx.AsyncClient, method: str, url: str, **kwargs) -> httpx.Response:
    for attempt in range(MAX_RETRIES_PER_REQUEST):
        response = await client.request(method, url, **kwargs)
        is_rate_limited = response.status_code == 429
        if not is_rate_limited:
            response.raise_for_status()
            return response

        retry_after = response.headers.get("Retry-After")
        delay = float(retry_after) if retry_after else BASE_RETRY_DELAY_SECONDS * (2 ** attempt)
        print(f"Rate limited (429) on {url}, retrying in {delay:.0f}s (attempt {attempt + 1}/{MAX_RETRIES_PER_REQUEST})...")
        await asyncio.sleep(delay)

    raise RuntimeError(f"Exceeded {MAX_RETRIES_PER_REQUEST} retries after repeated 429s for {url}")

# COMMAND ----------


async def pull_all_activity_list_entries(client: httpx.AsyncClient) -> list[dict]:
    entries: list[dict] = []
    offset = 0

    while True:
        response = await request_with_retry(
            client, "GET", f"{API_BASE_URL}{ACTIVITY_LIST_PATH}", params={"start": offset, "limit": PULL_PAGE_LIMIT}
        )
        payload = response.json()
        # Response shape (bare list vs. wrapped object) wasn't nailed down by the
        # throwaway exploration script — handle either rather than assume.
        page = payload if isinstance(payload, list) else payload.get("activities", [])
        if not page:
            break

        entries.extend(page)
        offset += len(page)
        has_more_pages = len(page) == PULL_PAGE_LIMIT
        if not has_more_pages:
            break
        await asyncio.sleep(INTER_REQUEST_DELAY_SECONDS)

    return entries


async def fetch_activity_detail(client: httpx.AsyncClient, activity_id: str) -> dict:
    response = await request_with_retry(client, "GET", f"{API_BASE_URL}{ACTIVITY_DETAIL_PATH.format(activity_id=activity_id)}")
    return response.json()


async def download_fit_bytes(client: httpx.AsyncClient, activity_id: str) -> bytes | None:
    response = await client.get(f"{API_BASE_URL}{ACTIVITY_DOWNLOAD_PATH.format(activity_id=activity_id)}")
    if response.status_code == 404:
        return None
    response.raise_for_status()

    with zipfile.ZipFile(io.BytesIO(response.content)) as archive:
        fit_entry_name = next(name for name in archive.namelist() if name.endswith("_ACTIVITY.fit"))
        return archive.read(fit_entry_name)

# COMMAND ----------


def parse_fit_session_fields(fit_bytes: bytes) -> dict[str, Any]:
    fit_file = fitparse.FitFile(io.BytesIO(fit_bytes))
    session_fields: dict[str, Any] = {}

    for message in fit_file.get_messages("session"):
        for field in message:
            # Garmin's feel/RPE fields (192/193) are undocumented and have no
            # named profile entry, so fitparse surfaces them as "unknown_<n>" —
            # key everything by its numeric def_num for a stable, field-id-based
            # name regardless of whether fitparse recognizes it.
            key = f"field_{field.def_num}"
            session_fields[key] = field.value

    return session_fields

# COMMAND ----------


def land_activities_to_volume(activities: list[ActivityLanding], ingested_at: datetime) -> int:
    if not activities:
        return 0

    landing_dir = f"{LANDING_VOLUME_PATH}/activity"
    os.makedirs(landing_dir, exist_ok=True)
    file_path = f"{landing_dir}/activity_{ingested_at.strftime('%Y%m%dT%H%M%S%f')}.jsonl"

    with open(file_path, "w") as landing_file:
        for activity in activities:
            row = {
                "natural_key": activity.activity_id,
                "raw_payload": json.dumps(
                    {
                        "list_entry": activity.list_entry,
                        "detail": activity.detail,
                        "fit_session_fields": activity.fit_session_fields,
                    },
                    default=str,
                ),
                "fit_feel_rpe_captured": activity.fit_feel_rpe_captured,
                "ingested_at": ingested_at.isoformat(),
            }
            landing_file.write(json.dumps(row) + "\n")

    return len(activities)


def archive_raw_fit_file(activity_id: str, fit_bytes: bytes) -> None:
    archive_dir = f"{LANDING_VOLUME_PATH}/fit_raw"
    os.makedirs(archive_dir, exist_ok=True)
    with open(f"{archive_dir}/{activity_id}.fit", "wb") as fit_file:
        fit_file.write(fit_bytes)

# COMMAND ----------


def write_run_metadata(
    job_id: str,
    run_id: str,
    started_at: datetime,
    finished_at: datetime,
    status: str,
    error_message: str | None,
    activity_count: int,
) -> None:
    spark.sql(
        f"""
        INSERT INTO {BRONZE_SCHEMA}.run_metadata
        VALUES (:job_id, :run_id, :started_at, :finished_at, :status, :error_message, :activity_count)
        """,
        args={
            "job_id": job_id,
            "run_id": run_id,
            "started_at": started_at,
            "finished_at": finished_at,
            "status": status,
            "error_message": error_message,
            "activity_count": activity_count,
        },
    )

# COMMAND ----------


async def build_activity_landing(client: httpx.AsyncClient, list_entry: dict) -> ActivityLanding:
    activity_id = str(list_entry["activityId"])
    detail = await fetch_activity_detail(client, activity_id)
    await asyncio.sleep(INTER_REQUEST_DELAY_SECONDS)

    fit_bytes = await download_fit_bytes(client, activity_id)
    session_fields: dict[str, Any] = {}
    if fit_bytes is not None:
        archive_raw_fit_file(activity_id, fit_bytes)
        session_fields = parse_fit_session_fields(fit_bytes)

    return ActivityLanding(
        activity_id=activity_id,
        list_entry=list_entry,
        detail=detail,
        fit_session_fields=session_fields,
        fit_feel_rpe_captured=FEEL_FIELD_NAME in session_fields and RPE_FIELD_NAME in session_fields,
    )


async def fetch_all_activities() -> list[ActivityLanding]:
    ensure_state_tables()

    api_key = load_api_key()
    access_token = await fetch_access_token(api_key)
    headers = {"Authorization": f"Bearer {access_token}"}

    async with httpx.AsyncClient(timeout=30, headers=headers) as client:
        list_entries = await pull_all_activity_list_entries(client)
        activities = []
        for list_entry in list_entries:
            activities.append(await build_activity_landing(client, list_entry))
            await asyncio.sleep(INTER_REQUEST_DELAY_SECONDS)

    return activities


async def fetch_bronze_with_metadata() -> None:
    job_id = dbutils.widgets.get("databricks_job_id")
    run_id = dbutils.widgets.get("databricks_run_id")
    started_at = datetime.now(timezone.utc)
    activity_count = 0
    status = "SUCCESS"
    error_message: str | None = None

    try:
        activities = await fetch_all_activities()
        ingested_at = datetime.now(timezone.utc)
        activity_count = land_activities_to_volume(activities, ingested_at)
        print(f"activity: full re-pull landed {activity_count} records")

        feel_rpe_count = sum(1 for activity in activities if activity.fit_feel_rpe_captured)
        print(f"activity: {feel_rpe_count}/{activity_count} records had FIT fields 192/193 present")
    except Exception as error:
        status = "FAILURE"
        error_message = str(error)
        raise
    finally:
        write_run_metadata(job_id, run_id, started_at, datetime.now(timezone.utc), status, error_message, activity_count)


# Databricks notebook cells run on an active asyncio event loop, so top-level
# `await` works here. If this specific runtime/compute raises a SyntaxError or
# RuntimeError on it, replace this line with: asyncio.run(fetch_bronze_with_metadata())
await fetch_bronze_with_metadata()
