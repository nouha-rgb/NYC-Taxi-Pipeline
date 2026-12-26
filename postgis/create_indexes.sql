-- ==========================================
-- 1. Spatial indexes (GiST)
-- ==========================================

CREATE INDEX IF NOT EXISTS idx_zones_geometry
ON taxi_zones
USING GIST (geometry);


CREATE INDEX IF NOT EXISTS idx_trips_pickup_geometry
ON taxi_trips
USING GIST (pickup_geometry);


CREATE INDEX IF NOT EXISTS idx_trips_dropoff_geometry
ON taxi_trips
USING GIST (dropoff_geometry);


-- ==========================================
-- 2. Temporal indexes (B-tree)
-- ==========================================

CREATE INDEX IF NOT EXISTS idx_trips_pickup_datetime
ON taxi_trips (pickup_datetime);


CREATE INDEX IF NOT EXISTS idx_trips_pickup_date
ON taxi_trips (pickup_date);


-- ==========================================
-- 3. Geographical zone indexes (B-tree)
-- ==========================================

CREATE INDEX IF NOT EXISTS idx_trips_pickup_zone
ON taxi_trips (pickup_zone_id);


CREATE INDEX IF NOT EXISTS idx_trips_dropoff_zone
ON taxi_trips (dropoff_zone_id);


-- ==========================================
-- 4. Update database statistics
-- ==========================================

ANALYZE taxi_zones;

ANALYZE taxi_trips;