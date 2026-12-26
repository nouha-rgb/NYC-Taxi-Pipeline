import os
from pymongo import MongoClient


# ==========================================
# 1. MongoDB configuration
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

    # ======================================
    # 2. Verify MongoDB connection
    # ======================================

    client.admin.command("ping")

    print("Connected to MongoDB successfully.")


    # ======================================
    # 3. Select database
    # ======================================

    db = client["taxi_db_2025"]


    # ======================================
    # 4. Create collection
    # ======================================

    if "taxi_trips" not in db.list_collection_names():

        db.create_collection("taxi_trips")

        print("Collection taxi_trips created.")

    else:

        print("Collection taxi_trips already exists.")


    # ======================================
    # 5. Verify database and collection
    # ======================================

    print("\n======================================")
    print(" MONGODB INITIALIZATION COMPLETED")
    print("======================================")

    print(f"Database: {db.name}")

    print(f"Collections: {db.list_collection_names()}")

    print(
        f"Total taxi documents: "
        f"{db.taxi_trips.count_documents({})}"
    )


except Exception as error:

    print(f"Initialization failed: {error}")
    raise


finally:

    client.close()

    print("\nMongoDB connection closed.")