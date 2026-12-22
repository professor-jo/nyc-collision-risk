-- P6.2: one row per H3 res-8 cell and hour. Crash history ends 7 days
-- before the predicted hour, because NYC publishes crashes days late.
{{ config(dist='h3_res8', sort='hour_ts') }}

WITH history AS (
  SELECT h3_res8, hour_ts, had_collision,
         DATE_PART('dow', hour_ts)   AS day_of_week,
         DATE_PART('hour', hour_ts)  AS hour_of_day,
         DATE_PART('month', hour_ts) AS month_of_year,
         SUM(collision_count) OVER (
           PARTITION BY h3_res8 ORDER BY hour_ts
           ROWS BETWEEN 336 PRECEDING AND 169 PRECEDING) AS crashes_7d,
         SUM(collision_count) OVER (
           PARTITION BY h3_res8 ORDER BY hour_ts
           ROWS BETWEEN 840 PRECEDING AND 169 PRECEDING) AS crashes_28d,
         AVG(CAST(had_collision AS FLOAT8)) OVER (
           PARTITION BY h3_res8, DATE_PART('dow', hour_ts), DATE_PART('hour', hour_ts)
           ORDER BY hour_ts
           ROWS BETWEEN 53 PRECEDING AND 2 PRECEDING) AS hour_of_week_rate
  FROM {{ ref('int_cell_hour_spine') }}
)
SELECT history.*,
       w.temperature_2m, w.precipitation, w.rain, w.snowfall,
       w.snow_depth, w.cloud_cover, w.wind_speed_10m, w.weather_code
FROM history
LEFT JOIN {{ ref('stg_weather_hourly') }} w ON w.hour_ts = history.hour_ts
WHERE history.hour_ts >= DATEADD(day, 371, CAST('{{ var("ml_start") }}' AS TIMESTAMP))
