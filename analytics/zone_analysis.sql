-- ==========================================
-- Q1: Top 10 pickup zones
-- ==========================================

SELECT
    z.zone_id,
    z.zone_name,
    z.borough,
    COUNT(*) AS total_pickups,
    ROUND(SUM(t.fare_amount)::numeric, 2)
        AS fare_revenue_usd
FROM taxi_trips t
JOIN taxi_zones z
    ON t.pickup_zone_id = z.zone_id
GROUP BY
    z.zone_id,
    z.zone_name,
    z.borough
ORDER BY total_pickups DESC, z.zone_id
LIMIT 10;


-- ==========================================
-- Q2: Top 10 dropoff zones
-- ==========================================

SELECT
    z.zone_id,
    z.zone_name,
    z.borough,
    COUNT(*) AS total_dropoffs
FROM taxi_trips t
JOIN taxi_zones z
    ON t.dropoff_zone_id = z.zone_id
GROUP BY
    z.zone_id,
    z.zone_name,
    z.borough
ORDER BY total_dropoffs DESC, z.zone_id
LIMIT 10;


-- ==========================================
-- Q3: Pickup activity by borough
-- ==========================================

SELECT
    z.borough,
    COUNT(*) AS total_trips,
    SUM(t.passenger_count) AS total_passengers,
    ROUND(SUM(t.fare_amount)::numeric, 2)
        AS fare_revenue_usd,
    ROUND(AVG(t.fare_amount)::numeric, 2)
        AS avg_fare_usd
FROM taxi_trips t
JOIN taxi_zones z
    ON t.pickup_zone_id = z.zone_id
GROUP BY z.borough
ORDER BY total_trips DESC;