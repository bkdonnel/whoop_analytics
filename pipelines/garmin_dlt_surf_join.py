# Databricks notebook source
# DLT Gold-tier join — third library file in the Garmin pipeline
# (pipelines/garmin_dlt_ingestion.py, pipelines/garmin_dlt_silver.py; wired
# into pipelines/garmin_dlt_ingestion_pipeline.json). Builds the
# predictor/target table the Phase 2 Surf model depends on: one row per surf
# session, joined to the Whoop cycle it falls inside and that cycle's
# recovery/sleep/prior-day-ACWR context. Join mechanics were decided
# 2026-12-15 and are recorded in full in CLAUDE.md's Phase 2 Surf section;
# this file is the first implementation of that design, not a new design.
#
# Lives in the Garmin pipeline, not Whoop's or a new third pipeline, because
# the output grain is "one row per Garmin surf activity" (Garmin-outward) and
# reading Whoop's already-stable Silver/Gold tables here is a one-directional,
# read-only dependency — it cannot destabilize Whoop's job the way adding
# Garmin code *into* Whoop's pipeline could (the reason the two pipelines were
# kept separate in the first place; see jobs/garmin_surf_ingestion_daily.json).
#
# Reads Garmin's own activity_silver via dlt.read() (it's part of this
# pipeline's graph), but Whoop's cycle_silver/recovery_silver/sleep_silver and
# cycle_acwr_gold via plain spark.read.table() — dlt.read()/dlt.read_stream()
# only resolve datasets defined within the *current* pipeline; an external
# Unity Catalog table (even one produced by another DLT pipeline) is read as
# an ordinary batch table reference instead. This is the standard, supported
# DLT pattern for referencing a table outside the pipeline's own graph.
#
# Cycle matching: range containment on cycle_start_at/cycle_end_at
# (cycle_start_at <= start_at AND (cycle_end_at IS NULL OR start_at <
# cycle_end_at)), not calendar-date string matching — every surf session
# logged so far starts 6-7:30am local, right at the cycle's wake boundary,
# where date matching would risk picking the wrong day. A LEFT join (not
# INNER) so a session that fails to match (e.g., a clock issue, or a session
# older than Whoop's own history) still appears in the table with nulls,
# flagged by the log-only cycle_matched expectation below, rather than being
# silently dropped.
#
# ACWR is read from the PRIOR day's row in cycle_acwr_gold, not the matched
# cycle's own row — deliberately, per CLAUDE.md: using the same cycle's ACWR
# would let the session's own strain leak into its own predictor. Recovery
# and sleep are filtered to score_state = 'SCORED', matching the same
# tiered-expectations convention whoop_dlt_gold.py already uses when reading
# Silver (an unscored record's score fields are null by design, and would
# otherwise just show up as null here instead of being filtered out cleanly).
#
# Filtered to sport_type_key = 'surfing_v2' — this pipeline's Garmin Silver
# layer lands every activity type, but the Phase 2 Surf model is specifically
# about surf, so the sport-type filter belongs here (the join/Gold step), per
# garmin_dlt_silver.py's own header note on where that filter should live.

# COMMAND ----------

import dlt
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

GARMIN_SILVER_SCHEMA = "bootcamp_students.bryan_garmin_silver"
WHOOP_SILVER_SCHEMA = "bootcamp_students.bryan_whoop_silver"
WHOOP_GOLD_SCHEMA = "bootcamp_students.bryan_whoop_gold"
SURF_GOLD_SCHEMA = "bootcamp_students.bryan_surf_gold"
SURF_SPORT_TYPE_KEY = "surfing_v2"

# COMMAND ----------


def _scored(df: DataFrame) -> DataFrame:
    return df.filter("score_state = 'SCORED'")

# COMMAND ----------


@dlt.table(
    name=f"{SURF_GOLD_SCHEMA}.surf_session_gold",
    comment="Gold: one row per surf session, joined to its containing Whoop cycle's recovery, prior-night sleep, and prior-day ACWR",
)
@dlt.expect_or_fail("activity_id_present", "activity_id IS NOT NULL")
@dlt.expect("cycle_matched", "whoop_cycle_id IS NOT NULL")
@dlt.expect("prior_day_acwr_available", "prior_day_acwr IS NOT NULL")
def surf_session_gold():
    surf_activities = (
        dlt.read(f"{GARMIN_SILVER_SCHEMA}.activity_silver")
        .filter(F.col("sport_type_key") == SURF_SPORT_TYPE_KEY)
        .alias("a")
    )

    cycles = spark.read.table(f"{WHOOP_SILVER_SCHEMA}.cycle_silver").alias("c")
    recovery = _scored(spark.read.table(f"{WHOOP_SILVER_SCHEMA}.recovery_silver")).alias("r")
    sleep = _scored(spark.read.table(f"{WHOOP_SILVER_SCHEMA}.sleep_silver")).alias("s")
    acwr = spark.read.table(f"{WHOOP_GOLD_SCHEMA}.cycle_acwr_gold")

    matched_cycle = surf_activities.join(
        cycles,
        (F.col("c.cycle_start_at") <= F.col("a.start_at"))
        & (F.col("c.cycle_end_at").isNull() | (F.col("a.start_at") < F.col("c.cycle_end_at"))),
        "left",
    )

    with_recovery = matched_cycle.join(recovery, F.col("c.cycle_id") == F.col("r.cycle_id"), "left")

    with_sleep = with_recovery.join(sleep, F.col("r.sleep_id") == F.col("s.sleep_id"), "left")

    same_day_acwr = acwr.select(
        F.col("cycle_id").alias("_same_day_acwr_cycle_id"),
        F.col("cycle_date").alias("_same_day_cycle_date"),
    )
    with_cycle_date = with_sleep.join(
        same_day_acwr, F.col("c.cycle_id") == F.col("_same_day_acwr_cycle_id"), "left"
    )

    prior_day_acwr = acwr.select(
        F.col("cycle_date").alias("_prior_cycle_date"),
        F.col("strain").alias("prior_day_strain"),
        F.col("acute_load_7d").alias("prior_day_acute_load_7d"),
        F.col("chronic_load_28d").alias("prior_day_chronic_load_28d"),
        F.col("acwr").alias("prior_day_acwr"),
    )
    with_prior_acwr = with_cycle_date.join(
        prior_day_acwr,
        F.col("_prior_cycle_date") == F.date_sub(F.col("_same_day_cycle_date"), 1),
        "left",
    )

    return with_prior_acwr.select(
        F.col("a.activity_id").alias("activity_id"),
        F.col("a.activity_name").alias("activity_name"),
        F.col("a.location_name").alias("location_name"),
        F.col("a.start_at").alias("surf_start_at"),
        F.col("a.end_at").alias("surf_end_at"),
        F.col("a.duration_seconds").alias("duration_seconds"),
        F.col("a.distance_meters").alias("distance_meters"),
        F.col("a.calories").alias("calories"),
        F.col("a.average_heart_rate").alias("garmin_average_heart_rate"),
        F.col("a.max_heart_rate").alias("garmin_max_heart_rate"),
        F.col("a.training_effect").alias("training_effect"),
        F.col("a.anaerobic_training_effect").alias("anaerobic_training_effect"),
        F.col("a.training_effect_label").alias("training_effect_label"),
        F.col("a.activity_training_load").alias("activity_training_load"),
        F.col("a.feel_rpe_captured").alias("feel_rpe_captured"),
        F.col("a.feel_score").alias("feel_score"),
        F.col("a.rpe_score").alias("rpe_score"),
        F.col("c.cycle_id").alias("whoop_cycle_id"),
        F.col("c.cycle_start_at").alias("whoop_cycle_start_at"),
        F.col("c.cycle_end_at").alias("whoop_cycle_end_at"),
        F.col("r.recovery_score").alias("same_day_recovery_score"),
        F.col("r.hrv_rmssd_milli").alias("same_day_hrv_rmssd_milli"),
        F.col("r.resting_heart_rate").alias("same_day_resting_heart_rate"),
        F.col("s.sleep_performance_percentage").alias("prior_night_sleep_performance_percentage"),
        F.col("s.sleep_efficiency_percentage").alias("prior_night_sleep_efficiency_percentage"),
        F.col("s.respiratory_rate").alias("prior_night_respiratory_rate"),
        "prior_day_strain",
        "prior_day_acute_load_7d",
        "prior_day_chronic_load_28d",
        "prior_day_acwr",
    )
