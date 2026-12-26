-- ==========================================
-- Q1: Taxi demand by hour
-- ==========================================

SELECT
    pickup_hour,
    COUNT(*) AS total_trips,
    SUM(passenger_count) AS total_passengers,
    ROUND(SUM(fare_amount)::numeric, 2)
        AS fare_revenue_usd,
    ROUND(AVG(trip_duration_minutes)::numeric, 2)
        AS avg_duration_minutes
FROM taxi_trips
GROUP BY pickup_hour
ORDER BY pickup_hour;


-- ==========================================
-- Q2: Top 5 busiest hours
-- ==========================================

SELECT
    pickup_hour,
    COUNT(*) AS total_trips
FROM taxi_trips
GROUP BY pickup_hour
ORDER BY total_trips DESC, pickup_hour
LIMIT 5;


-- ==========================================
-- Q3: Taxi demand by day of the week
-- ==========================================

SELECT
    pickup_day,
    COUNT(*) AS total_trips,
    ROUND(SUM(fare_amount)::numeric, 2)
        AS fare_revenue_usd
FROM taxi_trips
GROUP BY pickup_day
ORDER BY CASE pickup_day
    WHEN 'Monday' THEN 1
    WHEN 'Tuesday' THEN 2
    WHEN 'Wednesday' THEN 3
    WHEN 'Thursday' THEN 4
    WHEN 'Friday' THEN 5
    WHEN 'Saturday' THEN 6
    WHEN 'Sunday' THEN 7
END;


-- ==========================================
-- Q4: Daily taxi activity
-- ==========================================

SELECT
    pickup_date,
    COUNT(*) AS total_trips,
    ROUND(SUM(fare_amount)::numeric, 2)
        AS fare_revenue_usd
FROM taxi_trips
GROUP BY pickup_date
ORDER BY pickup_date;