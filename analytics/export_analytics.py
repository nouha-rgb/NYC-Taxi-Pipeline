import os
import csv
from pathlib import Path

import psycopg2


# ==========================================
# 1. Configuration
# ==========================================

ROOT = Path(__file__).resolve().parents[1]

ANALYTICS_DIR = ROOT / "analytics"

EXPORT_DIR = ROOT / "reports" / "analytics"

EXPORT_DIR.mkdir(parents=True, exist_ok=True)


# ==========================================
# 2. SQL files and output names
# ==========================================

analyses = {

    "business_kpis.sql": [
        "business_kpis"
    ],

    "temporal_analysis.sql": [
        "hourly_activity",
        "peak_hours",
        "weekday_activity",
        "daily_activity"
    ],

    "zone_analysis.sql": [
        "top_pickup_zones",
        "top_dropoff_zones",
        "borough_activity"
    ],

    "route_analysis.sql": [
        "popular_routes",
        "revenue_routes",
        "borough_routes",
        "same_zone_analysis"
    ],

    "fare_analysis.sql": [
        "payment_distribution",
        "fare_statistics",
        "distance_categories",
        "zone_revenue",
        "distance_fare_correlation"
    ],

    "geospatial_analysis.sql": [
        "pickup_density",
        "proximity_analysis",
        "distance_comparison",
        "distance_mismatch"
    ]
}


# ==========================================
# 3. Connect to PostGIS
# ==========================================

connection = psycopg2.connect(
    host=os.getenv("POSTGRES_HOST", "127.0.0.1"),
    port=int(os.getenv("POSTGRES_PORT", "5433")),
    database="taxi_db_2025",
    user="taxi_user",
    password=os.environ["POSTGRES_PASSWORD"]
)

connection.set_session(
    readonly=True,
    isolation_level="REPEATABLE READ"
)

exported_files = 0


try:

    with connection.cursor() as cursor:

        # ==================================
        # 4. Execute analytical queries
        # ==================================

        for sql_file, output_names in analyses.items():

            print(f"\nProcessing: {sql_file}")

            sql_content = (
                ANALYTICS_DIR / sql_file
            ).read_text(encoding="utf-8-sig")

            queries = [
                query.strip()
                for query in sql_content.split(";")
                if query.strip()
            ]

            if len(queries) != len(output_names):

                raise ValueError(
                    f"Unexpected query count in {sql_file}"
                )

            for query, output_name in zip(
                queries, output_names
            ):

                cursor.execute(query)

                columns = [
                    column[0]
                    for column in cursor.description
                ]

                rows = cursor.fetchall()

                output_path = (
                    EXPORT_DIR / f"{output_name}.csv"
                )

                # ==========================
                # 5. Export to CSV
                # ==========================

                with open(
                    output_path,
                    "w",
                    newline="",
                    encoding="utf-8"
                ) as file:

                    writer = csv.writer(file)

                    writer.writerow(columns)

                    writer.writerows(rows)

                exported_files += 1

                print(
                    f"[EXPORTED] {output_name}.csv"
                    f" | {len(rows)} rows"
                )

    print("\n======================================")
    print(" ANALYTICS EXPORT COMPLETED")
    print("======================================")

    print(f"Total exported files: {exported_files}")

    print(f"Export directory: {EXPORT_DIR}")


finally:

    connection.close()

    print("\nDatabase connection closed.")