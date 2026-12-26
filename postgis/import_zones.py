import json
import csv
import os
from pathlib import Path

import psycopg2


# ==========================================
# 1. Define project paths
# ==========================================

ROOT = Path(__file__).resolve().parents[1]

GEOJSON_PATH = (
    ROOT / "data" / "geo" / "taxi_zones_wgs84.geojson"
)


# ==========================================
# 2. Database configuration
# ==========================================

DB_CONFIG = {
    "host": "localhost",
    "port": 5433,
    "database": "taxi_db_2025",
    "user": "taxi_user",
    "password": os.environ["POSTGRES_PASSWORD"]
}


# ==========================================
# 3. Read GeoJSON file
# ==========================================

print("Reading geographical zones...")

with open(GEOJSON_PATH, "r", encoding="utf-8") as file:
    geojson_data = json.load(file)

features = geojson_data["features"]

print(f"Geographical features found: {len(features)}")


# ==========================================
# 4. Normalize property names
# ==========================================

def normalize_properties(properties):
    return {
        "".join(c for c in str(key).lower() if c.isalnum()): value
        for key, value in properties.items()
    }


# ==========================================
# 5. Read taxi zone lookup CSV if available
# ==========================================

lookup = {}

lookup_files = list(
    (ROOT / "data").rglob("taxi_zone_lookup*.csv")
)

if lookup_files:

    with open(
        lookup_files[0],
        "r",
        encoding="utf-8-sig"
    ) as file:

        for row in csv.DictReader(file):

            properties = normalize_properties(row)

            zone_id = int(properties["locationid"])

            lookup[zone_id] = properties

    print(f"Lookup records found: {len(lookup)}")

else:
    print("Using GeoJSON properties only.")


# ==========================================
# 6. Define SQL insertion query
# ==========================================

insert_query = """
INSERT INTO taxi_zones (
    zone_id,
    borough,
    zone_name,
    service_zone,
    geometry
)
VALUES (
    %s,
    %s,
    %s,
    %s,
    ST_Multi(
        ST_SetSRID(
            ST_GeomFromGeoJSON(%s),
            4326
        )
    )
)
ON CONFLICT (zone_id)
DO UPDATE SET
    borough = EXCLUDED.borough,
    zone_name = EXCLUDED.zone_name,
    service_zone = EXCLUDED.service_zone,
    geometry = EXCLUDED.geometry;
"""


# ==========================================
# 7. Connect to PostGIS
# ==========================================

connection = psycopg2.connect(**DB_CONFIG)

print("Connected to PostGIS successfully.")

cursor = connection.cursor()

imported_count = 0


# ==========================================
# 8. Import geographical zones
# ==========================================

try:

    for feature in features:

        properties = normalize_properties(
            feature["properties"]
        )

        zone_id = properties.get(
            "locationid",
            properties.get("zoneid", feature.get("id"))
        )

        if zone_id is None:
            raise ValueError("Missing geographical zone ID")

        zone_id = int(zone_id)

        metadata = lookup.get(zone_id, {})

        borough = (
            metadata.get("borough")
            or properties.get("borough")
        )

        zone_name = (
            metadata.get("zone")
            or properties.get("zone")
            or properties.get("zonename")
        )

        service_zone = (
            metadata.get("servicezone")
            or properties.get("servicezone")
        )

        geometry = feature["geometry"]

        if geometry is None:
            raise ValueError(
                f"Missing geometry for zone {zone_id}"
            )

        geometry_json = json.dumps(geometry)

        cursor.execute(
            insert_query,
            (
                zone_id,
                borough,
                zone_name,
                service_zone,
                geometry_json
            )
        )

        imported_count += 1

    # Save all inserted records
    connection.commit()

    print("\n======================================")
    print(" GEOGRAPHICAL IMPORT COMPLETED")
    print("======================================")

    print(f"Zones imported: {imported_count}")


    # ======================================
    # 9. Verify stored geographical zones
    # ======================================

    cursor.execute("""
        SELECT COUNT(*) FROM taxi_zones;
    """)

    total_zones = cursor.fetchone()[0]

    print(f"Total zones in PostGIS: {total_zones}")

    cursor.execute("""
        SELECT
            ST_GeometryType(geometry),
            ST_SRID(geometry),
            COUNT(*)
        FROM taxi_zones
        GROUP BY
            ST_GeometryType(geometry),
            ST_SRID(geometry);
    """)

    print("\nGeometry verification:")

    for row in cursor.fetchall():
        print(row)


except Exception as error:

    connection.rollback()

    print(f"Import failed: {error}")

    raise


finally:

    cursor.close()
    connection.close()

    print("\nDatabase connection closed.")