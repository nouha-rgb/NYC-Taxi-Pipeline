SELECT
    COUNT(*) AS total_trips,

    SUM(passenger_count) AS total_passengers,

    ROUND(
        SUM(fare_amount)::numeric, 2
    ) AS total_fare_revenue_usd,

    ROUND(
        AVG(fare_amount)::numeric, 2
    ) AS avg_fare_usd,

    ROUND(
        SUM(trip_distance_km)::numeric, 2
    ) AS total_distance_km,

    ROUND(
        AVG(trip_distance_km)::numeric, 2
    ) AS avg_distance_km,

    ROUND(
        AVG(trip_duration_minutes)::numeric, 2
    ) AS avg_duration_minutes,

    ROUND(
        AVG(average_speed_kmh)::numeric, 2
    ) AS avg_speed_kmh,

    ROUND(
        AVG(fare_per_km)::numeric, 2
    ) AS avg_fare_per_km

FROM taxi_trips;