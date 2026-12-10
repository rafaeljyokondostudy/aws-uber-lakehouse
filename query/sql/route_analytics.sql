SELECT
    d.route_name,

    COUNT(*) AS total_rides,
    ROUND(SUM(f.fare_amount), 2) AS total_revenue,
    ROUND(AVG(f.fare_amount), 2) AS average_fare,
    ROUND(SUM(f.distance_travelled), 2) AS total_distance_km,
    ROUND(AVG(f.distance_travelled), 2) AS average_distance_km,
    ROUND(AVG(f.speed), 2) AS average_speed_kmh,
    ROUND(AVG(f.duration), 2) AS average_duration_seconds,
    ROUND(AVG(f.driver_rating), 2) AS average_rating,
    ROUND(
        SUM(f.fare_amount) / NULLIF(SUM(f.distance_travelled), 0),
        2
    ) AS revenue_per_km

FROM uber_database.gold_fact_uber_rides f

INNER JOIN uber_database.gold_dim_route d
    ON f.route_key = d.route_key

GROUP BY
    d.route_name

ORDER BY
    total_revenue DESC;