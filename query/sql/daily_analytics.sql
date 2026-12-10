SELECT
    d.full_date,
    d.year,
    d.month,
    d.month_name,

    COUNT(*) AS total_rides,
    ROUND(SUM(f.fare_amount), 2) AS total_revenue,
    ROUND(AVG(f.fare_amount), 2) AS average_fare,
    ROUND(SUM(f.distance_travelled), 2) AS total_distance_km,
    ROUND(AVG(f.distance_travelled), 2) AS average_distance_km,
    ROUND(AVG(f.speed), 2) AS average_speed_kmh,
    ROUND(AVG(f.duration), 2) AS average_duration_seconds,
    ROUND(AVG(f.driver_rating), 2) AS average_rating

FROM uber_database.gold_fact_uber_rides f

INNER JOIN uber_database.gold_dim_date d
    ON f.date_key = d.date_key

GROUP BY
    d.full_date,
    d.year,
    d.month,
    d.month_name

ORDER BY
    d.full_date;