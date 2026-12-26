-- ==========================================
-- 1. Enable PostGIS
-- ==========================================

CREATE EXTENSION IF NOT EXISTS postgis;


-- ==========================================
-- 2. Create geographical zones table
-- ==========================================

CREATE TABLE IF NOT EXISTS taxi_zones (

    zone_id INTEGER PRIMARY KEY,

    borough VARCHAR(100),

    zone_name VARCHAR(150),

    service_zone VARCHAR(100),

    geometry GEOMETRY(MultiPolygon, 4326) NOT NULL

);


-- ==========================================
-- 3. Create taxi trips table
-- ==========================================

CREATE TABLE IF NOT EXISTS taxi_trips (

    -- Trip identification
    trip_id VARCHAR(100) PRIMARY KEY,

    -- Temporal information
    pickup_datetime TIMESTAMPTZ NOT NULL,
    dropoff_datetime TIMESTAMPTZ NOT NULL,

    -- Geographical zones
    pickup_zone_id INTEGER NOT NULL,
    dropoff_zone_id INTEGER NOT NULL,

    -- Geographical coordinates
    pickup_longitude DOUBLE PRECISION NOT NULL,
    pickup_latitude DOUBLE PRECISION NOT NULL,

    dropoff_longitude DOUBLE PRECISION NOT NULL,
    dropoff_latitude DOUBLE PRECISION NOT NULL,

    -- Original trip information
    passenger_count INTEGER NOT NULL,
    trip_distance_km DOUBLE PRECISION NOT NULL,
    fare_amount DOUBLE PRECISION NOT NULL,
    payment_type VARCHAR(50),
    status VARCHAR(50),

    -- Feature engineering
    trip_duration_minutes DOUBLE PRECISION,
    average_speed_kmh DOUBLE PRECISION,
    fare_per_km DOUBLE PRECISION,

    -- Temporal features
    pickup_hour INTEGER,
    pickup_day VARCHAR(20),
    pickup_date DATE,

    -- Geospatial features
    straight_line_distance_km DOUBLE PRECISION,
    same_zone BOOLEAN,

    -- PostGIS geometries
    pickup_geometry GEOMETRY(Point, 4326) NOT NULL,
    dropoff_geometry GEOMETRY(Point, 4326) NOT NULL,

    -- Validation information
    validation_status VARCHAR(20),

    -- Kafka metadata
    source_partition INTEGER,
    source_offset BIGINT,

    -- Database metadata
    inserted_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,

    -- Foreign keys
    CONSTRAINT fk_pickup_zone
        FOREIGN KEY (pickup_zone_id)
        REFERENCES taxi_zones(zone_id),

    CONSTRAINT fk_dropoff_zone
        FOREIGN KEY (dropoff_zone_id)
        REFERENCES taxi_zones(zone_id),

    -- Data quality constraints
    CONSTRAINT check_trip_duration
        CHECK (dropoff_datetime > pickup_datetime),

    CONSTRAINT check_distance
        CHECK (trip_distance_km > 0),

    CONSTRAINT check_fare
        CHECK (fare_amount >= 0),

    CONSTRAINT check_passengers
        CHECK (passenger_count > 0),

    CONSTRAINT check_pickup_hour
        CHECK (pickup_hour BETWEEN 0 AND 23)

);