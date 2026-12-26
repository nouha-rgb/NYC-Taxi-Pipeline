-- 1. Verify stored records and duplicates

SELECT
    COUNT(*) AS total_trips,
    COUNT(DISTINCT trip_id) AS unique_trips,
    COUNT(*) - COUNT(DISTINCT trip_id) AS duplicates
FROM taxi_trips;


-- 2. Verify spatial geometries

SELECT
    COUNT(*) AS total_trips,

    COUNT(*) FILTER (
        WHERE ST_IsValid(pickup_geometry)
        AND ST_IsValid(dropoff_geometry)
        AND ST_SRID(pickup_geometry) = 4326
        AND ST_SRID(dropoff_geometry) = 4326
    ) AS valid_spatial_trips

FROM taxi_trips;


-- 3. Verify geographical relationships

SELECT
    COUNT(*) AS total_trips,

    COUNT(*) FILTER (
        WHERE ST_Covers(
            p.geometry, t.pickup_geometry
        )
        AND ST_Covers(
            d.geometry, t.dropoff_geometry
        )
    ) AS correctly_located_trips

FROM taxi_trips t

JOIN taxi_zones p
    ON t.pickup_zone_id = p.zone_id

JOIN taxi_zones d
    ON t.dropoff_zone_id = d.zone_id;


-- 4. Verify geographical reference data

SELECT
    COUNT(*) AS total_zones
FROM taxi_zones;