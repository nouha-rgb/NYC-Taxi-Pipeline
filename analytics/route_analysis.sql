-- ==========================================
-- Q1: Top 10 most frequent routes
-- ==========================================

SELECT
    p.zone_name AS pickup_zone,
    d.zone_name AS dropoff_zone,
    COUNT(*) AS total_trips,

    ROUND(AVG(t.trip_distance_km)::numeric, 2)
        AS avg_distance_km,

    ROUND(AVG(t.trip_duration_minutes)::numeric, 2)
        AS avg_duration_minutes,

    ROUND(AVG(t.fare_amount)::numeric, 2)
        AS avg_fare_usd

FROM taxi_trips t

JOIN taxi_zones p
    ON t.pickup_zone_id = p.zone_id

JOIN taxi_zones d
    ON t.dropoff_zone_id = d.zone_id

GROUP BY
    p.zone_id,
    p.zone_name,
    d.zone_id,
    d.zone_name

ORDER BY total_trips DESC, p.zone_id, d.zone_id

LIMIT 10;


-- ==========================================
-- Q2: Top 10 routes by total fare revenue
-- ==========================================

SELECT
    p.zone_name AS pickup_zone,
    d.zone_name AS dropoff_zone,

    COUNT(*) AS total_trips,

    ROUND(SUM(t.fare_amount)::numeric, 2)
        AS fare_revenue_usd,

    ROUND(AVG(t.fare_amount)::numeric, 2)
        AS avg_fare_usd

FROM taxi_trips t

JOIN taxi_zones p
    ON t.pickup_zone_id = p.zone_id

JOIN taxi_zones d
    ON t.dropoff_zone_id = d.zone_id

GROUP BY
    p.zone_id,
    p.zone_name,
    d.zone_id,
    d.zone_name

ORDER BY fare_revenue_usd DESC, p.zone_id, d.zone_id

LIMIT 10;


-- ==========================================
-- Q3: Trips between boroughs
-- ==========================================

SELECT
    p.borough AS pickup_borough,
    d.borough AS dropoff_borough,

    COUNT(*) AS total_trips,

    ROUND(AVG(t.trip_distance_km)::numeric, 2)
        AS avg_distance_km,

    ROUND(SUM(t.fare_amount)::numeric, 2)
        AS fare_revenue_usd

FROM taxi_trips t

JOIN taxi_zones p
    ON t.pickup_zone_id = p.zone_id

JOIN taxi_zones d
    ON t.dropoff_zone_id = d.zone_id

GROUP BY p.borough, d.borough

ORDER BY total_trips DESC;


-- ==========================================
-- Q4: Same-zone vs different-zone trips
-- ==========================================

SELECT
    CASE
        WHEN same_zone = TRUE
            THEN 'Same zone'
        ELSE 'Different zones'
    END AS route_type,

    COUNT(*) AS total_trips,

    ROUND(
        100.0 * COUNT(*) /
        (SELECT COUNT(*) FROM taxi_trips), 2
    ) AS percentage,

    ROUND(AVG(trip_distance_km)::numeric, 2)
        AS avg_distance_km

FROM taxi_trips

GROUP BY same_zone

ORDER BY total_trips DESC;