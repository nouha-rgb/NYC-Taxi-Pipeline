import os

import psycopg2
from pymongo import MongoClient


# ==========================================
# 1. Database connections
# ==========================================

client = None
connection = None

try:

    client = MongoClient(
        host=os.getenv("MONGO_HOST", "127.0.0.1"),
        port=int(os.getenv("MONGO_PORT", "27017")),
        username="taxi_admin",
        password=os.environ["MONGO_PASSWORD"],
        authSource="admin",
        serverSelectionTimeoutMS=5000
    )

    client.admin.command("ping")

    collection = client["taxi_db_2025"]["taxi_trips"]

    connection = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "127.0.0.1"),
        port=int(os.getenv("POSTGRES_PORT", "5433")),
        database="taxi_db_2025",
        user="taxi_user",
        password=os.environ["POSTGRES_PASSWORD"]
    )


    # ======================================
    # 2. MongoDB verification
    # ======================================

    total = collection.count_documents({})

    mongo_ids = set(
        collection.distinct("trip_id")
    )

    duplicates = total - len(mongo_ids)

    valid = collection.count_documents({
        "validation_status": "VALID"
    })

    geojson = collection.count_documents({
        "pickup.location.type": "Point",
        "dropoff.location.type": "Point",
        "pickup.location.coordinates": {"$size": 2},
        "dropoff.location.coordinates": {"$size": 2}
    })

    print("\n===== MONGODB VERIFICATION =====")

    print(f"Total documents: {total}")
    print(f"Unique trip IDs: {len(mongo_ids)}")
    print(f"Duplicate trip IDs: {duplicates}")
    print(f"Valid trips: {valid}")
    print(f"Trips with GeoJSON points: {geojson}")


    # ======================================
    # 3. Retrieve PostGIS trip IDs
    # ======================================

    with connection.cursor() as cursor:

        cursor.execute(
            "SELECT trip_id FROM taxi_trips"
        )

        postgis_ids = {
            row[0] for row in cursor.fetchall()
        }


    # ======================================
    # 4. Cross-database consistency
    # ======================================

    matching = mongo_ids & postgis_ids

    only_mongo = mongo_ids - postgis_ids

    only_postgis = postgis_ids - mongo_ids

    print("\n===== DATABASE CONSISTENCY =====")

    print(f"PostGIS trips: {len(postgis_ids)}")
    print(f"MongoDB trips: {len(mongo_ids)}")
    print(f"Matching trips: {len(matching)}")
    print(f"Only in MongoDB: {len(only_mongo)}")
    print(f"Only in PostGIS: {len(only_postgis)}")


    # ======================================
    # 5. Final verification
    # ======================================

    passed = (
        total > 0
        and total == len(mongo_ids)
        and total == valid
        and total == geojson
        and mongo_ids == postgis_ids
    )

    if passed:

        print("\nALL STORAGE TESTS PASSED")

    else:

        raise RuntimeError(
            "DATABASE CONSISTENCY CHECK FAILED"
        )


finally:

    if client is not None:
        client.close()

    if connection is not None:
        connection.close()

    print("\nDatabase connections closed.")