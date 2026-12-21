-- P4.7 contributing factor findings: factors ranked by volume and by how
-- often their collisions hurt someone. "Unspecified" and "Does Not Apply"
-- are placeholders in the source data, not causes, so they are flagged.
-- Source: mart_collision_factors.

SELECT
    factor_name,
    LOWER(factor_name) IN ('unspecified', 'does not apply') AS is_placeholder,
    total_collisions,
    total_injuries,
    total_fatalities,
    injury_or_fatal_collision_pct
FROM {{ ref('mart_collision_factors') }}
ORDER BY total_collisions DESC
