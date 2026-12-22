'''
Silver ETL for hourly weather (P6.1).

Reads the raw Open-Meteo responses that the weather Lambda wrote to Bronze
(hours in UTC), and publishes nyc_collision_lakehouse.silver_weather_hourly
with one row per (borough, local_hour) in New York local time.

- Overlapping fetches (backfill vs daily, or consecutive daily runs) are
  resolved per (borough, UTC hour): the latest fetch with a reading wins.
- local_hour uses the same wall-clock form as crash_timestamp in
  silver_collisions, so the two join on equal timestamps.
- The November fall-back repeats 01:00 local, so two UTC hours map to one
  local hour. They collapse into one row: temperature, wind, cloud cover
  and snow depth are averaged; precipitation, rain and snowfall are summed;
  the more severe (higher) weather code is kept. hours_merged records it.
- The March spring-forward skips 02:00 local. No crash carries that label,
  so it needs no row.

Glue Data Quality rules run before the write, and the job fails without
publishing if any rule fails. The table is small, so each run rebuilds it.
'''

import sys

from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.utils import getResolvedOptions
from awsgluedq.transforms import EvaluateDataQuality
from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import (
    arrays_zip,
    avg,
    col,
    count,
    explode,
    first,
    from_utc_timestamp,
    max as max_,
    min as min_,
    row_number,
    round as round_,
    sum as sum_,
    to_timestamp,
)

args = getResolvedOptions(sys.argv, ["JOB_NAME", "BRONZE_BUCKET", "SILVER_BUCKET"])
bronze_bucket = args["BRONZE_BUCKET"]
silver_bucket = args["SILVER_BUCKET"]

spark = SparkSession.builder.getOrCreate()
glue_context = GlueContext(spark.sparkContext)

# Bronze times are UTC strings. Parse and store timestamps under a UTC
# session, as silver_collisions does, so wall-clock values stay as written.
spark.conf.set("spark.sql.session.timeZone", "UTC")

NYC_TIMEZONE = "America/New_York"
TABLE_NAME = "glue_catalog.nyc_collision_lakehouse.silver_weather_hourly"
TABLE_LOCATION = f"s3://{silver_bucket}/tables/silver_weather_hourly/"

AVERAGED = ["temperature_2m", "wind_speed_10m", "cloud_cover", "snow_depth"]
SUMMED = ["precipitation", "rain", "snowfall"]
VARIABLES = AVERAGED + SUMMED + ["weather_code"]

# ---- Read Bronze -----------------------------------------------------------

raw = (
    spark.read
    .option("multiLine", "true")
    .option("recursiveFileLookup", "true")
    .json(f"s3://{bronze_bucket}/weather/")
    .select("*", col("_metadata.file_path").alias("source_file"))
)

hourly = col("response.hourly")

# One row per borough per UTC hour per fetch. arrays_zip lines the lists
# up by position; the Lambda already refused any list whose length differs
# from time.
utc_rows = (
    raw
    .select(
        "borough",
        "requested_latitude",
        "requested_longitude",
        col("response.latitude").alias("grid_latitude"),
        col("response.longitude").alias("grid_longitude"),
        to_timestamp(col("fetched_at")).alias("fetched_at"),
        "source_file",
        explode(arrays_zip(
            hourly["time"].alias("time"),
            *[hourly[v].alias(v) for v in VARIABLES],
        )).alias("h"),
    )
    .select(
        "*",
        to_timestamp(col("h.time"), "yyyy-MM-dd'T'HH:mm").alias("utc_hour"),
        *[col(f"h.{v}").cast("double").alias(v) for v in VARIABLES],
    )
    .drop("h")
)

# ---- Latest reading per (borough, UTC hour) --------------------------------

# Prefer a fetch that has a reading, then the newest fetch. The archive
# can return nulls for hours it hasn't filled yet; an older fetch with a
# value beats a newer one without.
latest = Window.partitionBy("borough", "utc_hour").orderBy(
    col("temperature_2m").isNull(),
    col("fetched_at").desc(),
    col("source_file").desc(),
)

utc_latest = (
    utc_rows
    .withColumn("rank", row_number().over(latest))
    .filter(col("rank") == 1)
    .drop("rank")
    .withColumn("local_hour", from_utc_timestamp(col("utc_hour"), NYC_TIMEZONE))
)

# ---- One row per (borough, local hour) -------------------------------------

weather = (
    utc_latest
    .groupBy("borough", "local_hour")
    .agg(
        min_("utc_hour").alias("utc_hour_start"),
        count("*").alias("hours_merged"),
        *[round_(avg(v), 2).alias(v) for v in AVERAGED],
        *[round_(sum_(v), 2).alias(v) for v in SUMMED],
        max_("weather_code").cast("int").alias("weather_code"),
        first("grid_latitude").alias("grid_latitude"),
        first("grid_longitude").alias("grid_longitude"),
        first("requested_latitude").alias("requested_latitude"),
        first("requested_longitude").alias("requested_longitude"),
        max_("fetched_at").alias("fetched_at"),
    )
    .cache()
)

# ---- Glue Data Quality gate -------------------------------------------------

RULESET = """
Rules = [
    RowCount > 0,
    IsComplete "borough",
    IsComplete "local_hour",
    IsPrimaryKey "borough" "local_hour",
    ColumnValues "borough" in ["manhattan", "brooklyn", "queens", "bronx", "staten_island"],
    IsComplete "temperature_2m",
    ColumnValues "temperature_2m" between -40 and 50,
    ColumnValues "precipitation" >= 0,
    ColumnValues "snowfall" >= 0,
    ColumnValues "wind_speed_10m" between -0.01 and 200,
    ColumnValues "cloud_cover" between -0.01 and 100.01,
    ColumnValues "hours_merged" in [1, 2]
]
"""

dq_results = EvaluateDataQuality.apply(
    frame=DynamicFrame.fromDF(weather, glue_context, "silver_weather_hourly"),
    ruleset=RULESET,
    publishing_options={
        "dataQualityEvaluationContext": "silver_weather_hourly",
        "enableDataQualityCloudWatchMetrics": False,
        "enableDataQualityResultsPublishing": False,
    },
).toDF()

outcomes = dq_results.select("Rule", "Outcome", "FailureReason").collect()
print("=== P6.1 WEATHER DATA QUALITY ===")
for row in outcomes:
    print(f"{row['Outcome']}: {row['Rule']} {row['FailureReason'] or ''}")

failed = [row["Rule"] for row in outcomes if row["Outcome"] != "Passed"]
assert not failed, f"Weather data quality rules failed: {failed}"

# ---- Publish ------------------------------------------------------------------

weather.orderBy("borough", "local_hour").createOrReplaceTempView("weather_updates")

spark.sql(f"""
    CREATE OR REPLACE TABLE {TABLE_NAME}
    USING iceberg
    LOCATION '{TABLE_LOCATION}'
    TBLPROPERTIES (
        'format-version' = '2',
        'write.format.default' = 'parquet'
    )
    AS SELECT * FROM weather_updates
""")

summary = spark.sql(f"""
    SELECT borough, COUNT(*) AS hours, MIN(local_hour) AS first_hour,
           MAX(local_hour) AS last_hour, COUNT_IF(hours_merged = 2) AS fall_back_hours
    FROM {TABLE_NAME}
    GROUP BY borough ORDER BY borough
""").collect()
for row in summary:
    print(row.asDict())

spark.stop()
