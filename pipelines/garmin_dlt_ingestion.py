# Databricks notebook source
# DLT pipeline — reads the NDJSON files landed by
# notebooks/03_garmin_fetch_bronze.py (one file per fetch run) from the Volume
# landing zone, validates them with expectations, and upserts into the final
# `activity` Bronze table in bootcamp_students.bryan_garmin_bronze. Runs in
# TRIGGERED mode, as the second task in
# jobs/garmin_surf_ingestion_daily.json, after the fetch task lands that run's
# file. A separate pipeline/job from the Whoop one (see
# jobs/garmin_surf_ingestion_daily.json for why) rather than a fourth library
# file in whoop_dlt_ingestion_pipeline.json.
#
# Only two structural expectations for now, since Garmin's activity JSON shape
# isn't as well-understood as Whoop's (confirmed only via a throwaway
# exploration script, not official docs — see
# notebooks/03_garmin_fetch_bronze.py's header). natural_key_present catches
# our own fetch step landing something broken. feel_rpe_captured_check is
# deliberately a log-only `expect`, not `expect_or_fail`: a session's feel/RPE
# rating (Garmin Connect app-side Self Evaluation, confirmed 2026-12-21 — see
# notebooks/03_garmin_fetch_bronze.py's header; this is not a FIT-file/watch
# feature on this project's hardware) can legitimately be missing — not yet
# rated, or outside the app's retroactive-rating window — so that should never
# fail the job. Tracking the pass rate here turns "how much of the surf
# history actually has a feel/RPE rating" into something visible in the DLT
# event log / Pipeline Health, instead of only discoverable by manually
# re-querying Bronze each time.
#
# No Silver layer yet (see IMPLEMENTATION.md Phase 9 step 3) — building it
# before the feel/RPE field semantics are confirmed against real entered
# values would mean guessing at a schema for the one thing this whole phase
# exists to capture. Bronze lands the full raw shape (list entry, detail
# payload, and every numeric FIT session field) so nothing is lost while that
# confirmation is still pending; flattening into typed Silver columns is next
# once it lands.

# COMMAND ----------

import dlt
from pyspark.sql import DataFrame

LANDING_VOLUME_PATH = "/Volumes/bootcamp_students/bryan_garmin_bronze/landing"
CHECKPOINT_BASE = f"{LANDING_VOLUME_PATH}/checkpoints"
LANDING_SCHEMA = "natural_key STRING, raw_payload STRING, feel_rpe_captured BOOLEAN, ingested_at TIMESTAMP"

# COMMAND ----------


def _read_raw_landing() -> DataFrame:
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", f"{CHECKPOINT_BASE}/activity_schema")
        .schema(LANDING_SCHEMA)
        .load(f"{LANDING_VOLUME_PATH}/activity")
    )

# COMMAND ----------


@dlt.table(name="raw_activity", comment="Bronze: raw Garmin activity records landed by the fetch notebook", table_properties={"quality": "bronze"})
def raw_activity():
    return _read_raw_landing()


@dlt.view(name="activity_validated")
@dlt.expect_or_fail("natural_key_present", "natural_key IS NOT NULL")
@dlt.expect("feel_rpe_captured_check", "feel_rpe_captured = true")
def activity_validated():
    return dlt.read_stream("raw_activity")


dlt.create_streaming_table(name="activity", table_properties={"quality": "bronze"})
dlt.apply_changes(
    target="activity",
    source="activity_validated",
    keys=["natural_key"],
    sequence_by="ingested_at",
)
