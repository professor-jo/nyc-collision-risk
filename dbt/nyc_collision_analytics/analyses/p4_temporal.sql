-- P4.7 temporal findings: collisions and injury rate by time of day and weekday.
-- Source: mart_collision_temporal. crash_day_of_week: 1 = Sunday ... 7 = Saturday.

SELECT
    time_of_day,
    crash_day_of_week,
    SUM(total_collisions) AS total_collisions,
    SUM(total_injuries) AS total_injuries,
    SUM(total_fatalities) AS total_fatalities,
    ROUND(
        100.0 * SUM(fatal_collisions + injury_collisions)
        / NULLIF(SUM(total_collisions), 0),
        1
    ) AS injury_or_fatal_collision_pct
FROM {{ ref('mart_collision_temporal') }}
GROUP BY GROUPING SETS ((time_of_day), (crash_day_of_week))
ORDER BY time_of_day, crash_day_of_week
