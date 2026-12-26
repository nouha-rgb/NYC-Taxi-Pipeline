-- ==========================================
-- Q1. General taxi trip statistics
-- ==========================================

SELECT
    COUNT(*) AS total_trips,

    ROUND(AVG(trip_distance_km)::NUMERIC, 2)
        AS avg_distance_km,

    ROUND(AVG(trip_duration_minutes)::NUMERIC, 2)
        AS avg_duration_minutes,

    ROUND(AVG(fare_amount)::NUMERIC, 2)
        AS avg_fare,

    ROUND(SUM(fare_amount)::NUMERIC, 2)
        AS total_revenue,

    ROUND(AVG(average_speed_kmh)::NUMERIC, 2)
        AS avg_speed_kmh

FROM taxi_trips;


-- ==========================================
-- Q2. Top 5 most popular pickup zones
-- ==========================================

SELECT
    z.zone_id,
    z.zone_name,
    z.borough,

    COUNT(*) AS total_pickups

FROM taxi_trips t

JOIN taxi_zones z
    ON t.pickup_zone_id = z.zone_id

GROUP BY
    z.zone_id,
    z.zone_name,
    z.borough

ORDER BY total_pickups DESC

LIMIT 5;


-- ==========================================
-- Q3. Spatial search: Midtown Center
-- ==========================================

SELECT
    t.trip_id,
    z.zone_name,
    z.borough,
    t.trip_distance_km,
    t.fare_amount

FROM taxi_trips t

JOIN taxi_zones z
    ON ST_Covers(
        z.geometry,
        t.pickup_geometry
    )

WHERE z.zone_id = 161;


-- ==========================================
-- Q4. Find pickups within 1 km
-- of a reference point in Manhattan
-- ==========================================

SELECT
    trip_id,
    pickup_zone_id,
    fare_amount,

    ROUND(
        ST_Distance(
            pickup_geometry::geography,
            ST_SetSRID(
                ST_MakePoint(-73.9774, 40.7582),
                4326
            )::geography
        )::NUMERIC,
        2
    ) AS distance_meters

FROM taxi_trips

WHERE ST_DWithin(
    pickup_geometry::geography,

    ST_SetSRID(
        ST_MakePoint(-73.9774, 40.7582),
        4326
    )::geography,

    1000
)

ORDER BY distance_meters;


-- ==========================================
-- Q5. Analyze query execution performance
-- ==========================================

EXPLAIN (ANALYZE, BUFFERS)

SELECT
    t.trip_id,
    t.fare_amount

FROM taxi_trips t

JOIN taxi_zones z
    ON ST_Covers(
        z.geometry,
        t.pickup_geometry
    )

WHERE z.zone_id = 161;