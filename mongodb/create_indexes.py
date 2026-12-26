import os

from pymongo import MongoClient, ASCENDING, GEOSPHERE


# ==========================================
# 1. Connect to MongoDB
# ==========================================

client = MongoClient(
    host="127.0.0.1",
    port=27017,
    username="taxi_admin",
    password=os.environ["MONGO_PASSWORD"],
    authSource="admin",
    serverSelectionTimeoutMS=5000
)

try:

    client.admin.command("ping")

    db = client["taxi_db_2025"]

    collection = db["taxi_trips"]

    print("Connected to MongoDB successfully.")


    # ======================================
    # 2. Create geographical indexes
    # ======================================

    collection.create_index(
        [("pickup.location", GEOSPHERE)],
        name="idx_pickup_location"
    )

    collection.create_index(
        [("dropoff.location", GEOSPHERE)],
        name="idx_dropoff_location"
    )

    print("Geographical indexes created.")


    # ======================================
    # 3. Create temporal indexes
    # ======================================

    collection.create_index(
        [("pickup.datetime", ASCENDING)],
        name="idx_pickup_datetime"
    )

    collection.create_index(
        [("pickup.date", ASCENDING)],
        name="idx_pickup_date"
    )

    print("Temporal indexes created.")


    # ======================================
    # 4. Create zone indexes
    # ======================================

    collection.create_index(
        [("pickup.zone_id", ASCENDING)],
        name="idx_pickup_zone"
    )

    collection.create_index(
        [("dropoff.zone_id", ASCENDING)],
        name="idx_dropoff_zone"
    )

    print("Zone indexes created.")


    # ======================================
    # 5. Verify all indexes
    # ======================================

    print("\n======================================")
    print(" MONGODB INDEX CREATION COMPLETED")
    print("======================================")

    indexes = list(collection.list_indexes())

    for index in indexes:

        print(
            f"Name: {index['name']} | "
            f"Key: {dict(index['key'])}"
        )

    print(f"\nTotal indexes: {len(indexes)}")


finally:

    client.close()

    print("\nMongoDB connection closed.")