WITH driver_metrics AS (
    SELECT
        driver_key,
        COUNT(*) AS total_rides,
        SUM(fare_amount) AS total_revenue,
        AVG(fare_amount) AS average_fare,
        SUM(distance_travelled) AS total_distance_km,
        AVG(distance_travelled) AS average_distance_km,
        AVG(speed) AS average_speed_kmh,
        AVG(duration) AS average_duration_seconds,
        AVG(driver_rating) AS average_rating
    FROM uber_database.gold_fact_uber_rides
    GROUP BY driver_key
)

SELECT
    d.driver_number,
    m.total_rides,
    ROUND(m.total_revenue, 2) AS total_revenue,
    ROUND(m.average_fare, 2) AS average_fare,
    ROUND(m.total_distance_km, 2) AS total_distance_km,
    ROUND(m.average_distance_km, 2) AS average_distance_km,
    ROUND(m.average_speed_kmh, 2) AS average_speed_kmh,
    ROUND(m.average_duration_seconds, 2) AS average_duration_seconds,
    ROUND(m.average_rating, 2) AS average_rating,
    ROUND(
        m.total_revenue / NULLIF(m.total_distance_km, 0),
        2
    ) AS revenue_per_km
FROM driver_metrics m
INNER JOIN uber_database.gold_dim_driver d
    ON m.driver_key = d.driver_key
ORDER BY m.total_revenue DESC;