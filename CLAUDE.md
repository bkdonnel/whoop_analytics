# CLAUDE.md

## Project

Whoop Analytics Pipeline — see `README.md` for full project scope, differentiation strategy, data sources, stack, and build sequencing, and `IMPLEMENTATION.md` for the phased build plan and current progress. As of 2026-11-30, Phase 0 (project setup) through Phase 7 (dashboard frontend) are all complete — the full pipeline-to-dashboard story works end-to-end, live at `https://whoop-analytics.vercel.app`. Phase 8 (end-to-end validation) is mostly done too: a week of unattended scheduler-triggered runs confirmed, and a recruiter-readability pass on the live dashboard caught and fixed a real percentile-caption bug (`dashboard/lib/metrics.ts`'s `ordinal()`); the one remaining item (deliberately breaking something to confirm retries/alerting actually fire) was explicitly deferred by the user rather than risking a live credential — though two real incidents since have exercised related gaps anyway, both found and fixed the same day (2026-12-14): the daily job's schedule sat silently `PAUSED` for 11 days (last run 2026-12-03, caught only by the public dashboard's own Pipeline Health panel going "Overdue," since a paused schedule never fails a task and so never triggers the failure-alert email), and the dashboard export's timestamp serialization (`default=str` on a naive UTC `datetime`) made every date-keyed trend chart, and the Pipeline Health freshness calc itself, read dates/elapsed-time wrong by the viewer's UTC offset. See `IMPLEMENTATION.md` Phase 8 for both. The alerting gap the first incident exposed (a paused schedule never fails a task, so Databricks' own `email_notifications.on_failure` never fires) is now closed, 2026-12-29: `notebooks/02_export_dashboard_data.py`'s `export_dashboard_data()` pings an external healthchecks.io dead-man's-switch as its last step on every fully successful run, deliberately independent of Databricks so the watchdog can't be taken out by the same class of fault it's meant to catch; healthchecks.io alerts by email itself if ~26 hours pass with no ping. Verified end-to-end against a live `jobs run-now`. See `IMPLEMENTATION.md` Phase 8 for detail. Phase 9 (Garmin surf data, stretch) now has a working, deployed Bronze layer, not just a confirmed API: `notebooks/03_garmin_fetch_bronze.py` and `pipelines/garmin_dlt_ingestion.py` pull, FIT-parse, and land Garmin activities into `bootcamp_students.bryan_garmin_bronze.activity` daily via their own job (`garmin_surf_ingestion_daily`, separate from Whoop's, verified end-to-end against live data). The feel/RPE data this phase's modeling plan depends on was originally thought blocked on a watch setting, but a correction on 2026-12-21 found the real mechanism is the Garmin Connect app's own Self Evaluation flow (not any on-device watch feature — confirmed absent on this Instinct 2 Solar), already captured for free via the existing `detail` JSON payload; 8 of the user's 11 logged surf sessions now have confirmed, scale-mapped feel/RPE data (see `IMPLEMENTATION.md` Phase 9 step 2's correction). As of 2026-12-22, Garmin also has a deployed Silver layer: `pipelines/garmin_dlt_silver.py` (a second library file in the same DLT pipeline as `garmin_dlt_ingestion.py`) flattens Bronze's raw activity JSON into a typed `activity_silver` table in a new `bootcamp_students.bryan_garmin_silver` schema — same `dlt.read()`-not-`dlt.read_stream()` pattern as Whoop's Silver, for the same apply-changes-target reason, confirmed against real field paths (including an explicit UTC-safe parse of Garmin's non-`Z`-suffixed `startTimeGMT`) before deploying, and verified end-to-end: all 11 activities land with correct timestamps and `feel_score`/`rpe_score` matching Bronze's `feel_rpe_captured` flag exactly (see `IMPLEMENTATION.md` Phase 9 step 4). The Garmin/Whoop join is also now built and deployed: `pipelines/garmin_dlt_surf_join.py` (a third library file in the Garmin pipeline) implements the 2026-12-15 join design exactly — matching each surf session into the Whoop cycle containing it by time-range containment, pulling same-day recovery, prior-night sleep, and the **prior** day's ACWR (not the matched cycle's own, to avoid leakage) — publishing `surf_session_gold` to a new `bootcamp_students.bryan_surf_gold` schema, verified end-to-end against all 11 real sessions. What's still not built is the predictor/target model itself and the dashboard's Surf section — session volume (11) remains below the ~20+ floated as a sensible modeling minimum. Code is pushed to a public GitHub remote (`github.com/bkdonnel/whoop_analytics`), a Whoop developer app is registered, and the Databricks workspace/schemas/secret scope are set up (see `IMPLEMENTATION.md` for the shared-metastore schema layout this required). Ingestion/transformation is one DLT pipeline (`pipelines/whoop_dlt_ingestion_pipeline.json`) spanning three library files: `notebooks/01_whoop_fetch_bronze.py` calls the Whoop API (OAuth, full backfill, incremental pulls, 429 backoff) and lands raw NDJSON into a Unity Catalog Volume; `pipelines/whoop_dlt_ingestion.py` (Auto Loader + tiered `@dlt.expect`/`@dlt.expect_or_fail` expectations + `apply_changes` upsert) turns that into the final `recovery`/`cycle`/`sleep`/`workout` Bronze tables; `pipelines/whoop_dlt_silver.py` flattens those into typed, consistently-named Silver tables (`recovery_silver`/`cycle_silver`/`sleep_silver`/`workout_silver` in `bryan_whoop_silver`), re-running the same tiered expectations against the flattened columns; `pipelines/whoop_dlt_gold.py` computes the derived metrics locked in this file's Dashboard content design section — ACWR, a 60-day rolling-percentile baseline, lagged Strain↔Recovery correlation, and Recovery momentum — into `bryan_whoop_gold`. It runs **unattended, daily at 9:00 AM America/Los_Angeles**, via a scheduled three-task Databricks Job (`jobs/whoop_bronze_ingestion_daily.json`: fetch, then DLT refresh, then `notebooks/02_export_dashboard_data.py`) with retries and failure email alerting — verified end-to-end against live data, including the expectations correctly catching a genuine Whoop data oddity without blocking the pipeline, the Silver layer's own expectations catching three real Bronze→Silver field/type mismatches during its first deploy, the Gold layer's derived metrics checking out as physiologically sane (e.g. Strain→next-day-Recovery correlation consistently negative, as sports science predicts), not just error-free, and the dashboard export landing all nine Gold/Silver/Pipeline-Health JSON files in the private Cloudflare R2 bucket on a live `jobs run-now`. The Silver layer's tables read Bronze via `dlt.read()` (batch/materialized view), not `dlt.read_stream()` — Bronze tables are `apply_changes` targets that receive `MERGE` writes whenever Whoop revises an already-scored record, which broke the unattended job in production on 2026-11-19 (`DELTA_SOURCE_TABLE_IGNORE_CHANGES`) when a streaming read hit a real update for the first time; see `IMPLEMENTATION.md` Phase 4 for the incident and fix. The dashboard frontend (`/dashboard`, Next.js on Vercel) is live and publicly viewable with zero Databricks login required, reading the R2 export server-side and revalidating on-demand within seconds of each daily job run — see "Dashboard architecture" below for the design, and `IMPLEMENTATION.md` Phase 7 for build/verification details. Note: the dashboard export reads Gold's five tables *and* `sleep_silver`/`workout_silver` directly, not Gold alone — Gold only ever computed derived insights (ACWR/baseline/correlation/momentum) and has no passthrough tables for the Sleep/Workout domains' plain Today/Trends data, so the export fills that gap itself rather than Gold growing passthrough tables that would just copy Silver.

## Dashboard architecture (decided 2026-11-21)

Reached via a `/grilling` session after the original plan (embed a Databricks AI/BI Dashboard publicly via a service-principal + token-server "external embedding" mechanism, per `README.md`'s original "Recruiter accessibility" section and `IMPLEMENTATION.md`'s original Phase 6/7) was reopened and replaced. Reasons for the reopen: distrust that the embedding mechanism would actually deliver frictionless public access, not wanting a live Databricks SQL warehouse as a runtime dependency for every dashboard view, and wanting real visual/brand control that a vendor dashboard tool's editor doesn't give — the chart+caption presentation convention below already pushes past what a stock BI tool renders well.

- **No Databricks AI/BI Dashboard, no service principal, no token server.** The dashboard has zero runtime dependency on Databricks compute. Phase 7 as originally scoped (service principal + token server + external embedding) is dropped entirely, not just deferred.
- **Data export, not live query.** A new Databricks Job task, added after the Gold-layer DLT refresh, queries Gold (+ `run_metadata` for Pipeline Health) and exports it as JSON — the fuller Gold-layer history, not just pre-computed 7/30/90-day windows, so that adding a new chart/window/caption later is pure frontend work, not a pipeline redeploy. This keeps the side-effecting work (HTTP uploads, webhook calls) in an imperative Job task rather than forced into DLT's declarative `@dlt.table` model, the same split already used between `01_whoop_fetch_bronze.py` (imperative, external API) and the DLT pipeline (declarative transforms).
- **Cloudflare R2** (S3-compatible, zero egress) holds that JSON. The bucket is private — credentials live in the Databricks secret scope (for the export step) and as Vercel environment variables (for the Next.js app's server-side fetch). Never fetched client-side, so the bucket's existence/structure is never exposed to a viewer's browser.
- **Next.js app, deployed on Vercel**, in `/dashboard` in this same repo (not a separate repo — one place tells the whole pipeline+dashboard story to a recruiter browsing GitHub). Fetches the R2 export server-side; computes the 7/30/90-day windows and caption text in app code, not pre-baked in Databricks.
- **Freshness**: the export step's last action, after uploading fresh JSON to R2, calls Vercel's on-demand revalidation API. The Next.js app itself never redeploys for a data refresh — only its server-side data cache gets invalidated, so new data is live within seconds of the pipeline finishing, matching the "unattended daily" precision the rest of this pipeline already holds itself to. A failure in this step should alert the same way `fetch_bronze`/`dlt_refresh` already do (retries + failure email) — a silently-stale dashboard would undercut the Pipeline Health panel's own "last successful sync freshness" tile.
- **Differentiation framing**: `README.md`'s story shifts from "solved public embedding of a vendor BI tool" to "built a custom analytics app end-to-end, decoupled from needing Databricks compute at view time" — the decoupling itself is a legitimate, nameable engineering decision, not just a fallback.

## Dashboard content design (decided 2026-11-11)

Core principle: every metric on the dashboard should be something Whoop's native app doesn't already surface. This is the organizing criterion for metric selection project-wide, not just the "1-2 bonus metrics" framing in the README — plain trend charts of raw Whoop metrics are *not* differentiated on their own, since Whoop's app already supports custom-range trend views with overlays.

### Phase 1 — Whoop metrics

- All four domains in scope from the start (Recovery, Sleep, Strain, Workouts), shallow headline + trend per domain initially. Deepen later rather than gold-plating one domain before the pipeline proves out end-to-end.
- Two time views per domain: a "Today" snapshot and rolling trend charts (7/30/90-day).
- No manual/exogenous logging (alcohol, travel, stress, etc.). Whoop's public API v2 doesn't expose Journal/behavior-tag data anyway (confirmed via third-party developer docs — Terra, Thryve — as of 2026), and scope is deliberately limited to automated Whoop/Garmin ingestion only.
- Derived/novel metrics:
  - **ACWR** — computed on Whoop's daily Strain score (not a custom HR-based load model), 7-day acute / 28-day chronic ratio.
  - **Personal rolling-percentile baseline** — 60-day trailing window, replacing Whoop's population-normed scoring.
  - **Lagged correlation** — Strain(day N) → Recovery(N+1), and Recovery(N) → same-day Strain capacity. Start at 1-day lag; candidates for later: Sleep performance → next-day HRV/RHR, respiratory-rate trend → downstream recovery dip.
  - **Recovery-score momentum** — 7-day MA vs 28-day MA crossover, on Recovery score only (not HRV, not a composite — keeps it legible).
- **Pipeline-health panel**, visible on the public dashboard (not just internal logging): last successful sync freshness, % of days with complete data, data-quality test pass rate. Deliberately excludes raw row/record counts (not legible to a viewer without more context).

### Phase 2 — Surf (stretch, once Garmin session volume exists)

- Target/outcome metric: self-rated **"feel" score**, logged via Garmin Connect's Self Evaluation flow — this is the thing Whoop structurally cannot see, which is the point of this phase's question. (Confirmed 2026-12-21, against the user's own real entries, not FIT fields: this is app-side Garmin Connect data (`detail.summaryDTO.directWorkoutFeel`/`directWorkoutRpe` from the activity detail API), not an on-device watch feature — the original FIT-field-192/193 plan was a dead end on this hardware (Instinct 2 Solar has no on-device Self Evaluation at all). `feel` is a 0-100 scale in quarters, `0=Very Weak` through `100=Very Strong`; `rpe` is the selected Borg CR10 level (0-10) times 10. See `IMPLEMENTATION.md` Phase 9 step 2's correction for the full finding.)
- Predictor candidates to test (not pre-ranked — let the model surface what matters): morning recovery score, prior-night sleep performance, cumulative strain/ACWR heading into the session.
- **Join mechanics (decided 2026-12-15)**: match each Garmin activity's start time into the Whoop *cycle* that contains it (`cycle_silver.cycle_start_at <= start_time AND (cycle_end_at IS NULL OR start_time < cycle_end_at)`), not by matching calendar-date strings — a Whoop cycle is a wake-to-wake window, not midnight-to-midnight, and every surf session logged so far starts 6-7:30am local, right at that boundary, where date-string matching would risk picking the wrong day's cycle. From the resolved `cycle_id`: same-day recovery comes from `recovery_silver` (same `cycle_id`); prior-night sleep comes from `recovery_silver.sleep_id` → `sleep_silver` (Whoop already encodes this link, no separate date-matching needed); cumulative strain/ACWR comes from `cycle_acwr_gold` for the **prior** `cycle_id`, deliberately not the same one — using the same cycle's ACWR would let the session's own strain leak into its own predictor. Grain is one row per surf session (join is Garmin-activities-outward, i.e. an inner join), so a day with no session simply produces no row — correct, since there's no feel rating to predict on a day you didn't surf.

### Dashboard structure

Five sections: **Today / Trends / Derived Insights / Pipeline Health / Surf** (Surf added once Phase 2 has data). "Derived Insights" groups ACWR, lagged correlation, and momentum together specifically so the uniqueness story is legible to a recruiter skimming the dashboard, rather than buried inside Trends.

### Presentation convention

Correlation and momentum results are shown as a **chart + a short generated caption** summarizing the finding in plain language (e.g., "Over your last 90 days, strain above 14 was followed by a recovery drop of ~8 points the next day, r = 0.42"). Never a bare stat tile alone, never chart-only.


# Coding Standards & Conventions

## General Python
- Use functional, declarative programming — avoid classes where possible
- Prefer iteration and modularization over code duplication
- Use descriptive variable names with auxiliary verbs (e.g., `is_active`, `has_permission`)
- Use lowercase with underscores for directories and files (e.g., `routers/user_routes.py`)
- Favor named exports for routes and utility functions
- Use the Receive an Object, Return an Object (RORO) pattern
- Use `def` for pure/synchronous functions and `async def` for asynchronous operations
- Type hints required on all function signatures
- Prefer Pydantic `BaseModel` over raw dictionaries for input validation
- No emojis or symbols in any Python files

## Code Style
- Avoid unnecessary curly braces in conditional statements
- Omit curly braces for single-line conditionals
- Use concise one-line syntax for simple conditionals (e.g., `if condition: do_something()`)

## File Structure
Each module should follow this order:
1. Exported router
2. Sub-routes
3. Utilities
4. Static content
5. Types (models, schemas)

## FastAPI
- Use functional components (plain functions) and Pydantic models for validation and response schemas
- Use declarative route definitions with explicit return type annotations
- Prefer lifespan context managers over `@app.on_event("startup")` / `@app.on_event("shutdown")`
- Use middleware for logging, error monitoring, and performance optimization
- Use `HTTPException` for expected errors modeled as specific HTTP responses
- Use middleware for unexpected errors, logging, and error monitoring
- Refer to FastAPI docs for Data Models, Path Operations, and Middleware best practices

## Database & Async
- Use async functions for all I/O-bound tasks (database calls, external API requests)
- Minimize blocking I/O operations — async required for all DB and external requests
- Preferred async DB libraries: `asyncpg` or `aiomysql`
- Use SQLAlchemy 2.0 for ORM features when needed

## Performance
- Implement caching for static and frequently accessed data (Redis or in-memory)
- Use lazy loading for large datasets and substantial API responses
- Optimize data serialization/deserialization with Pydantic
