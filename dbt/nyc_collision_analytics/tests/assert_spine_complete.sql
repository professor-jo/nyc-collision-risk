-- Fails if a cell-hour is missing or a crash was lost.
WITH spine AS (
  SELECT COUNT(*) AS n,
         COUNT(DISTINCT h3_res8) * COUNT(DISTINCT hour_ts) AS expected_n,
         SUM(collision_count) AS crashes
  FROM {{ ref('int_cell_hour_spine') }}
),
source_crashes AS (
  SELECT COUNT(*) AS crashes FROM {{ ref('stg_collisions') }}
  WHERE h3_res8 IS NOT NULL
    AND crash_timestamp >= '{{ var("ml_start") }}'
    AND crash_timestamp <  '{{ var("ml_end") }}'
)
SELECT * FROM spine CROSS JOIN source_crashes
WHERE spine.n <> spine.expected_n OR spine.crashes <> source_crashes.crashes
