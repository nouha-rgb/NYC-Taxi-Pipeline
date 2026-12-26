import os
import json
from pathlib import Path

import psycopg2


# ==========================================
# 1. Configure output directory
# ==========================================

OUTPUT_DIR = Path(__file__).resolve().parent / "data"

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

output_file = OUTPUT_DIR / "taxi_zones.geojson"


# ==========================================
# 2. Connect to PostGIS
# ==========================================

conn = psycopg2.connect(
    host=os.getenv("POSTGRES_HOST", "127.0.0.1"),
    port=int(os.getenv("POSTGRES_PORT", "5433")),
    database="taxi_db_2025",
    user="taxi_user",
    password=os.environ["POSTGRES_PASSWORD"]
)


# ==========================================
# 3. Export geographical zones and KPIs
# ==========================================

query = """
SELECT json_build_object(
    'type', 'FeatureCollection',

    'features', json_agg(
        json_build_object(
            'type', 'Feature',

            'geometry',
            ST_AsGeoJSON(z.geometry)::json,

            'properties', json_build_object(
                'zone_id', z.zone_id,
                'zone_name', z.zone_name,
                'borough', z.borough,
                'service_zone', z.service_zone,

                'pickup_count',
                COALESCE(p.trip_count, 0),

                'dropoff_count',
                COALESCE(d.trip_count, 0),

                'total_fares_usd',
                COALESCE(p.total_fares, 0)
            )
        )
        ORDER BY z.zone_id
    )
)

FROM taxi_zones z

LEFT JOIN (
    SELECT
        pickup_zone_id,
        COUNT(*) AS trip_count,
        SUM(fare_amount) AS total_fares

    FROM taxi_trips

    GROUP BY pickup_zone_id

) p ON z.zone_id = p.pickup_zone_id

LEFT JOIN (
    SELECT
        dropoff_zone_id,
        COUNT(*) AS trip_count

    FROM taxi_trips

    GROUP BY dropoff_zone_id

) d ON z.zone_id = d.dropoff_zone_id;
"""


# ==========================================
# 4. Generate GeoJSON file
# ==========================================

try:

    with conn.cursor() as cursor:

        cursor.execute(query)

        geojson = cursor.fetchone()[0]

    with open(output_file, "w", encoding="utf-8") as file:

        json.dump(
            geojson,
            file,
            ensure_ascii=False
        )

    print("\n=============================================")
    print(" TAXI ZONE EXPORT COMPLETED")
    print("=============================================")

    print(f"Total exported zones: {len(geojson['features'])}")

    print(f"Output file: {output_file}")

finally:

    conn.close()

    print("\nDatabase connection closed.")