-- P6.2: hourly weather for the ML spine.
-- Manhattan stands in for citywide weather.
SELECT CAST(local_hour AS TIMESTAMP) AS hour_ts,
       temperature_2m, precipitation, rain, snowfall,
       snow_depth, cloud_cover, wind_speed_10m, weather_code
FROM {{ source('silver', 'silver_weather_hourly') }}
WHERE borough = 'manhattan'
