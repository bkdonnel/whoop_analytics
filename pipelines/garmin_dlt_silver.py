# Databricks notebook source
# DLT Silver layer for Garmin — second library file in the same pipeline as
# garmin_dlt_ingestion.py (see pipelines/garmin_dlt_ingestion_pipeline.json),
# same reasoning as whoop_dlt_silver.py: reading Bronze's `activity` table via
# dlt.read_stream() only works within one compiled pipeline graph, and even
# then it's the wrong call — `activity` is an apply_changes target (Bronze
# upserts by natural_key every run, since this project does a full
# re-pull/re-land of the whole activity list rather than an incremental
# cursor — see notebooks/03_garmin_fetch_bronze.py's header), so it receives
# MERGE writes on every run, not just appends. A streaming read of an
# apply_changes target breaks the first time a row gets re-merged rather than
# freshly inserted (DELTA_SOURCE_TABLE_IGNORE_CHANGES) — hit for real on the
# Whoop side 2026-11-19 (see IMPLEMENTATION.md Phase 4). Reading via dlt.read()
# (batch/materialized view) here from the start avoids repeating that
# incident, since Garmin's Bronze table has the exact same apply_changes
# shape as Whoop's.
#
# Field paths below are confirmed against this account's real landed rows
# (11 activities, queried directly via the SQL Statement Execution API before
# writing this file — not guessed from the throwaway exploration script that
# originally confirmed the API shape). All 11 rows have every field below
# populated — no observed nulls — so only activity_id gets an
# `expect_or_fail`, matching Bronze's/Whoop Silver's own "structural problem
# can only mean our own fetch step broke" reasoning; everything else is a
# log-only range check, since a single odd Garmin value isn't fixed by
# retrying.
#
# Timestamp handling: `detail.summaryDTO.startTimeGMT` (e.g.
# "2026-12-10T14:24:57.0") carries no "Z"/offset, unlike Whoop's payloads —
# confirmed via this account's own data that it IS already UTC civil time
# (appending "Z" and parsing, then converting to America/Los_Angeles, exactly
# reproduces `startTimeLocal`'s digits for every sampled row). Parsed with an
# explicit appended "Z" rather than relying on from_json's schema-level
# TimestampType inference, specifically because this project already shipped
# one real bug (IMPLEMENTATION.md Phase 8, 2026-12-14) from an ambiguous
# no-timezone-marker timestamp string being silently misinterpreted
# downstream — not repeating that pattern at ingestion time just because it
# happened at export time before.
#
# `directWorkoutFeel`/`directWorkoutRpe` use `-1` as a real Garmin Connect
# sentinel for "prompted but not yet answered" (confirmed 2026-12-21, see
# CLAUDE.md's Phase 2 Surf section) — nulled out here rather than left as -1,
# so no downstream consumer of feel_score/rpe_score has to know about the
# sentinel to avoid treating it as a real low rating.
#
# No sport-type filter here. This pipeline lands every Garmin activity, not
# just surf sessions (confirmed all 11 landed rows so far happen to be
# "surfing_v2", but the fetch notebook pulls the whole activity list) —
# filtering to surf belongs in the not-yet-built Whoop join/Gold layer
# (IMPLEMENTATION.md Phase 9 step 4), the same separation of concerns Whoop's
# own Silver/Gold split already uses.

# COMMAND ----------

import dlt
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

SILVER_SCHEMA = "bootcamp_students.bryan_garmin_silver"
SELF_EVAL_UNANSWERED_SENTINEL = -1

ACTIVITY_PAYLOAD_SCHEMA = T.StructType([
    T.StructField("detail", T.StructType([
        T.StructField("activityId", T.LongType()),
        T.StructField("activityName", T.StringType()),
        T.StructField("locationName", T.StringType()),
        T.StructField("activityTypeDTO", T.StructType([
            T.StructField("typeKey", T.StringType()),
        ])),
        T.StructField("timeZoneUnitDTO", T.StructType([
            T.StructField("timeZone", T.StringType()),
        ])),
        T.StructField("summaryDTO", T.StructType([
            T.StructField("startTimeGMT", T.StringType()),
            T.StructField("duration", T.DoubleType()),
            T.StructField("movingDuration", T.DoubleType()),
            T.StructField("distance", T.DoubleType()),
            T.StructField("averageSpeed", T.DoubleType()),
            T.StructField("maxSpeed", T.DoubleType()),
            T.StructField("calories", T.DoubleType()),
            T.StructField("averageHR", T.DoubleType()),
            T.StructField("maxHR", T.DoubleType()),
            T.StructField("minHR", T.DoubleType()),
            T.StructField("trainingEffect", T.DoubleType()),
            T.StructField("anaerobicTrainingEffect", T.DoubleType()),
            T.StructField("trainingEffectLabel", T.StringType()),
            T.StructField("activityTrainingLoad", T.DoubleType()),
            T.StructField("moderateIntensityMinutes", T.IntegerType()),
            T.StructField("vigorousIntensityMinutes", T.IntegerType()),
            T.StructField("directWorkoutFeel", T.DoubleType()),
            T.StructField("directWorkoutRpe", T.DoubleType()),
        ])),
    ])),
])

# COMMAND ----------


def _flatten() -> DataFrame:
    return (
        dlt.read("activity")
        .withColumn("payload", F.from_json("raw_payload", ACTIVITY_PAYLOAD_SCHEMA))
        .select(
            F.col("payload.detail.activityId").alias("activity_id"),
            F.col("payload.detail.activityName").alias("activity_name"),
            F.col("payload.detail.locationName").alias("location_name"),
            F.col("payload.detail.activityTypeDTO.typeKey").alias("sport_type_key"),
            F.col("payload.detail.timeZoneUnitDTO.timeZone").alias("timezone_name"),
            F.col("payload.detail.summaryDTO.startTimeGMT").alias("start_at_gmt_raw"),
            F.col("payload.detail.summaryDTO.duration").alias("duration_seconds"),
            F.col("payload.detail.summaryDTO.movingDuration").alias("moving_duration_seconds"),
            F.col("payload.detail.summaryDTO.distance").alias("distance_meters"),
            F.col("payload.detail.summaryDTO.averageSpeed").alias("average_speed_mps"),
            F.col("payload.detail.summaryDTO.maxSpeed").alias("max_speed_mps"),
            F.col("payload.detail.summaryDTO.calories").alias("calories"),
            F.col("payload.detail.summaryDTO.averageHR").alias("average_heart_rate"),
            F.col("payload.detail.summaryDTO.maxHR").alias("max_heart_rate"),
            F.col("payload.detail.summaryDTO.minHR").alias("min_heart_rate"),
            F.col("payload.detail.summaryDTO.trainingEffect").alias("training_effect"),
            F.col("payload.detail.summaryDTO.anaerobicTrainingEffect").alias("anaerobic_training_effect"),
            F.col("payload.detail.summaryDTO.trainingEffectLabel").alias("training_effect_label"),
            F.col("payload.detail.summaryDTO.activityTrainingLoad").alias("activity_training_load"),
            F.col("payload.detail.summaryDTO.moderateIntensityMinutes").alias("moderate_intensity_minutes"),
            F.col("payload.detail.summaryDTO.vigorousIntensityMinutes").alias("vigorous_intensity_minutes"),
            F.col("payload.detail.summaryDTO.directWorkoutFeel").alias("direct_workout_feel_raw"),
            F.col("payload.detail.summaryDTO.directWorkoutRpe").alias("direct_workout_rpe_raw"),
            "feel_rpe_captured",
            "ingested_at",
        )
    )

# COMMAND ----------


@dlt.table(
    name=f"{SILVER_SCHEMA}.activity_silver",
    comment="Silver: one row per Garmin activity (all sport types), fields flattened/typed, feel/RPE sentinel-nulled",
)
@dlt.expect_or_fail("activity_id_present", "activity_id IS NOT NULL")
@dlt.expect("duration_positive", "duration_seconds > 0")
@dlt.expect("distance_non_negative", "distance_meters >= 0")
def activity_silver():
    flattened = _flatten()
    with_start_at = flattened.withColumn(
        "start_at", F.to_timestamp(F.concat(F.col("start_at_gmt_raw"), F.lit("Z")))
    )
    with_end_at = with_start_at.withColumn(
        "end_at",
        F.expr("start_at + make_interval(0, 0, 0, 0, 0, 0, duration_seconds)"),
    )
    with_feel_rpe = with_end_at.withColumn(
        "feel_score",
        F.when(F.col("direct_workout_feel_raw") == SELF_EVAL_UNANSWERED_SENTINEL, F.lit(None))
        .otherwise(F.col("direct_workout_feel_raw")),
    ).withColumn(
        "rpe_score",
        F.when(F.col("direct_workout_rpe_raw") == SELF_EVAL_UNANSWERED_SENTINEL, F.lit(None))
        .otherwise(F.col("direct_workout_rpe_raw")),
    )

    return with_feel_rpe.select(
        "activity_id",
        "activity_name",
        "location_name",
        "sport_type_key",
        "start_at",
        "end_at",
        "timezone_name",
        "duration_seconds",
        "moving_duration_seconds",
        "distance_meters",
        "average_speed_mps",
        "max_speed_mps",
        "calories",
        "average_heart_rate",
        "max_heart_rate",
        "min_heart_rate",
        "training_effect",
        "anaerobic_training_effect",
        "training_effect_label",
        "activity_training_load",
        "moderate_intensity_minutes",
        "vigorous_intensity_minutes",
        "feel_rpe_captured",
        "feel_score",
        "rpe_score",
        "ingested_at",
    )
