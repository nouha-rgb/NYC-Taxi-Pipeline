-- ==========================================
-- Q1: Top 10 zones by pickup density
-- ==========================================

WITH zone_activity AS (

    SELECT
        z.zone_id,
        z.zone_name,
        z.borough,

        COUNT(t.trip_id) AS total_pickups,

        ST_Area(z.geometry::geography)
            / 1000000.0 AS area_km2

    FROM taxi_zones z

    JOIN taxi_trips t
        ON z.zone_id = t.pickup_zone_id

    GROUP BY
        z.zone_id,
        z.zone_name,
        z.borough,
        z.geometry
)

SELECT
    zone_id,
    zone_name,
    borough,
    total_pickups,

    ROUND(area_km2::numeric, 3)
        AS area_km2,

    ROUND(
        (total_pickups / NULLIF(area_km2, 0))::numeric,
        2
    ) AS pickups_per_km2

FROM zone_activity

ORDER BY pickups_per_km2 DESC NULLS LAST, zone_id

LIMIT 10;


-- ==========================================
-- Q2: Taxi activity within a 1 km radius
-- ==========================================

SELECT
    COUNT(*) AS total_trips,

    SUM(passenger_count) AS total_passengers,

    ROUND(SUM(fare_amount)::numeric, 2)
        AS fare_revenue_usd,

    ROUND(AVG(fare_amount)::numeric, 2)
        AS avg_fare_usd

FROM taxi_trips

WHERE ST_DWithin(

    pickup_geometry::geography,

    ST_SetSRID(
        ST_MakePoint(-73.9774, 40.7582),
        4326
    )::geography,

    1000

);


-- ==========================================
-- Q3: Recorded distance vs straight-line
--     distance
-- ==========================================

SELECT
    CASE
        WHEN same_zone = TRUE
            THEN 'Same zone'
        ELSE 'Different zones'
    END AS route_type,

    COUNT(*) AS total_trips,

    ROUND(AVG(trip_distance_km)::numeric, 2)
        AS avg_recorded_distance_km,

    ROUND(AVG(straight_line_distance_km)::numeric, 2)
        AS avg_straight_line_km,

    ROUND(
        AVG(
            trip_distance_km
            - straight_line_distance_km
        )::numeric,
        2
    ) AS avg_distance_difference_km

FROM taxi_trips

GROUP BY same_zone;


-- ==========================================
-- Q4: Trips where estimated straight-line
--     distance exceeds recorded distance
-- ==========================================

SELECT
    COUNT(*) AS total_trips,

    COUNT(*) FILTER (
        WHERE straight_line_distance_km
            > trip_distance_km
    ) AS trips_with_distance_mismatch,

    ROUND(
        100.0 * COUNT(*) FILTER (
            WHERE straight_line_distance_km
                > trip_distance_km
        ) / NULLIF(COUNT(*), 0),
        2
    ) AS mismatch_percentage

FROM taxi_trips;