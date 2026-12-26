-- ==========================================
-- Q1: Payment method distribution
-- ==========================================

SELECT
    payment_type,
    COUNT(*) AS total_trips,

    ROUND(
        100.0 * COUNT(*) /
        (SELECT COUNT(*) FROM taxi_trips), 2
    ) AS percentage,

    ROUND(SUM(fare_amount)::numeric, 2)
        AS fare_revenue_usd,

    ROUND(AVG(fare_amount)::numeric, 2)
        AS avg_fare_usd

FROM taxi_trips

GROUP BY payment_type

ORDER BY total_trips DESC;


-- ==========================================
-- Q2: Fare statistics
-- ==========================================

SELECT
    ROUND(MIN(fare_amount)::numeric, 2)
        AS min_fare_usd,

    ROUND(MAX(fare_amount)::numeric, 2)
        AS max_fare_usd,

    ROUND(AVG(fare_amount)::numeric, 2)
        AS avg_fare_usd,

    ROUND(
        PERCENTILE_CONT(0.5)
        WITHIN GROUP (ORDER BY fare_amount)::numeric,
        2
    ) AS median_fare_usd,

    ROUND(STDDEV(fare_amount)::numeric, 2)
        AS std_fare_usd

FROM taxi_trips;


-- ==========================================
-- Q3: Fare analysis by distance category
-- ==========================================

WITH distance_categories AS (

    SELECT
        *,
        CASE
            WHEN trip_distance_km < 2
                THEN '1. Short: < 2 km'

            WHEN trip_distance_km < 5
                THEN '2. Medium: 2-5 km'

            WHEN trip_distance_km < 10
                THEN '3. Long: 5-10 km'

            ELSE '4. Very long: >= 10 km'

        END AS distance_category

    FROM taxi_trips
)

SELECT
    distance_category,
    COUNT(*) AS total_trips,

    ROUND(AVG(trip_distance_km)::numeric, 2)
        AS avg_distance_km,

    ROUND(AVG(fare_amount)::numeric, 2)
        AS avg_fare_usd,

    ROUND(SUM(fare_amount)::numeric, 2)
        AS fare_revenue_usd,

    ROUND(AVG(fare_per_km)::numeric, 2)
        AS avg_fare_per_km

FROM distance_categories

GROUP BY distance_category

ORDER BY distance_category;


-- ==========================================
-- Q4: Top 10 pickup zones by fare revenue
-- ==========================================

SELECT
    z.zone_id,
    z.zone_name,
    z.borough,

    COUNT(*) AS total_trips,

    ROUND(SUM(t.fare_amount)::numeric, 2)
        AS fare_revenue_usd,

    ROUND(AVG(t.fare_amount)::numeric, 2)
        AS avg_fare_usd

FROM taxi_trips t

JOIN taxi_zones z
    ON t.pickup_zone_id = z.zone_id

GROUP BY
    z.zone_id,
    z.zone_name,
    z.borough

ORDER BY fare_revenue_usd DESC, z.zone_id

LIMIT 10;


-- ==========================================
-- Q5: Distance and fare correlation
-- ==========================================

SELECT
    ROUND(
        CORR(trip_distance_km, fare_amount)::numeric,
        4
    ) AS distance_fare_correlation

FROM taxi_trips;