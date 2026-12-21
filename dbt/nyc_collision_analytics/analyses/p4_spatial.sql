-- P4.7 spatial findings: how concentrated collisions are across H3 res-9 cells.
-- Source: mart_collision_hotspots. Ranks cells by collisions and reports the
-- share of located collisions held by the busiest 1%, 5% and 10% of cells.

WITH ranked AS (
    SELECT
        total_collisions,
        ROW_NUMBER() OVER (ORDER BY total_collisions DESC) AS cell_rank,
        COUNT(*) OVER () AS cells,
        SUM(total_collisions) OVER () AS located_collisions
    FROM {{ ref('mart_collision_hotspots') }}
)

SELECT
    MAX(cells) AS cells,
    MAX(located_collisions) AS located_collisions,
    SUM(CASE WHEN total_collisions = 1 THEN 1 ELSE 0 END) AS single_collision_cells,
    ROUND(100.0 * SUM(CASE WHEN cell_rank <= cells * 0.01 THEN total_collisions END) / MAX(located_collisions), 1) AS top_1pct_cells_share,
    ROUND(100.0 * SUM(CASE WHEN cell_rank <= cells * 0.05 THEN total_collisions END) / MAX(located_collisions), 1) AS top_5pct_cells_share,
    ROUND(100.0 * SUM(CASE WHEN cell_rank <= cells * 0.10 THEN total_collisions END) / MAX(located_collisions), 1) AS top_10pct_cells_share
FROM ranked
