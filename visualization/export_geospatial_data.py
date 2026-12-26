import os
import csv
import psycopg2
from pathlib import Path

# Output directory
OUTPUT_DIR = Path(__file__).resolve().parent / "data"
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

output_file = OUTPUT_DIR / "taxi_trips.csv"

# Connect to PostGIS
conn = psycopg2.connect(
    host="localhost",
    port=5433,
    database="taxi_db_2025",
    user="taxi_user",
    password=os.environ["POSTGRES_PASSWORD"]
)

query = """
SELECT
    trip_id,
    pickup_datetime,
    dropoff_datetime,
    pickup_zone_id,
    dropoff_zone_id,
    pickup_longitude,
    pickup_latitude,
    dropoff_longitude,
    dropoff_latitude,
    passenger_count,
    trip_distance_km,
    fare_amount,
    payment_type,
    trip_duration_minutes,
    average_speed_kmh,
    fare_per_km,
    pickup_hour,
    pickup_day,
    pickup_date,
    straight_line_distance_km,
    same_zone,
    validation_status
FROM taxi_trips
ORDER BY pickup_datetime, trip_id
"""

try:
    with conn.cursor() as cur:
        cur.execute("SET TIME ZONE 'UTC'")

        with open(output_file, "w", encoding="utf-8", newline="") as f:
            cur.copy_expert(
                f"COPY ({query}) TO STDOUT WITH CSV HEADER",
                f
            )

    with open(output_file, encoding="utf-8", newline="") as f:
        total_trips = sum(1 for _ in csv.DictReader(f))

    print("=" * 45)
    print("GEOSPATIAL DATA EXPORT COMPLETED")
    print("=" * 45)
    print(f"Total exported trips: {total_trips}")
    print(f"Output file: {output_file}")

finally:
    conn.close()