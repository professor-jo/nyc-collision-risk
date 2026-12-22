-- P6.2: one row for every H3 res-8 cell and every hour in the training
-- window, including hours with no crash. Hours come from the weather
-- table, since dim_time only has hours in which a crash happened.
{{ config(dist='h3_res8', sort='hour_ts') }}

WITH crashes AS (
  SELECT h3_res8,
         CAST(DATE_TRUNC('hour', crash_timestamp) AS TIMESTAMP) AS hour_ts,
         COUNT(*) AS collision_count
  FROM {{ ref('stg_collisions') }}
  WHERE h3_res8 IS NOT NULL
    AND crash_timestamp >= '{{ var("ml_start") }}'
    AND crash_timestamp <  '{{ var("ml_end") }}'
  GROUP BY 1, 2
),
cells AS (SELECT DISTINCT h3_res8 FROM crashes),
hours AS (
  SELECT hour_ts FROM {{ ref('stg_weather_hourly') }}
  WHERE hour_ts >= '{{ var("ml_start") }}' AND hour_ts < '{{ var("ml_end") }}'
)
SELECT cells.h3_res8, hours.hour_ts,
       COALESCE(crashes.collision_count, 0) AS collision_count,
       CASE WHEN crashes.collision_count > 0 THEN 1 ELSE 0 END AS had_collision
FROM cells
CROSS JOIN hours
LEFT JOIN crashes
  ON crashes.h3_res8 = cells.h3_res8 AND crashes.hour_ts = hours.hour_ts
