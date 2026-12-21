-- P4.7 severity findings: severity mix and who gets hurt, by borough.
-- Sources: fact_collision with dim_location (borough). Collisions without a
-- usable location, or in a cell without a borough, are "Unknown".

SELECT
    COALESCE(l.borough, 'Unknown') AS borough,
    COUNT(*) AS total_collisions,
    ROUND(100.0 * SUM(CASE WHEN f.severity_category <> 'No Injury' THEN 1 ELSE 0 END) / COUNT(*), 1) AS injury_or_fatal_pct,
    SUM(f.number_of_persons_killed) AS killed,
    SUM(f.number_of_pedestrians_injured + f.number_of_pedestrians_killed) AS pedestrian_casualties,
    SUM(f.number_of_cyclist_injured + f.number_of_cyclist_killed) AS cyclist_casualties,
    SUM(f.number_of_motorist_injured + f.number_of_motorist_killed) AS motorist_casualties
FROM {{ ref('fact_collision') }} f
LEFT JOIN {{ ref('dim_location') }} l
    ON f.location_key = l.location_key
GROUP BY ROLLUP (COALESCE(l.borough, 'Unknown'))
ORDER BY total_collisions DESC
