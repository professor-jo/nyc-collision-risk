-- Recounts one sample hour's 7- and 28-day crash history straight from
-- the spine by date, and fails if the window functions disagree.
WITH direct AS (
  SELECT h3_res8,
         SUM(CASE WHEN hour_ts >= '2026-02-01 12:00:00' THEN collision_count ELSE 0 END) AS c7,
         SUM(collision_count) AS c28
  FROM {{ ref('int_cell_hour_spine') }}
  WHERE hour_ts >= '2026-01-11 12:00:00' AND hour_ts < '2026-02-08 12:00:00'
  GROUP BY 1
)
SELECT f.h3_res8, f.crashes_7d, direct.c7, f.crashes_28d, direct.c28
FROM {{ ref('ml_cell_hour_features') }} f
JOIN direct ON direct.h3_res8 = f.h3_res8
WHERE f.hour_ts = '2026-02-15 12:00:00'
  AND (f.crashes_7d <> direct.c7 OR f.crashes_28d <> direct.c28)
