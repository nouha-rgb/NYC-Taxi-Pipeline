import os
from pymongo import MongoClient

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

    collection = client["taxi_db_2025"]["taxi_trips"]

    # ======================================
    # 2. Define the aggregation pipeline
    # ======================================

    pipeline = [
        {
            "$group": {
                "_id": None,

                "total_trips": {
                    "$sum": 1
                },

                "total_passengers": {
                    "$sum": "$metrics.passenger_count"
                },

                "total_fare_revenue_usd": {
                    "$sum": "$metrics.fare_amount"
                },

                "avg_fare_usd": {
                    "$avg": "$metrics.fare_amount"
                },

                "total_distance_km": {
                    "$sum": "$metrics.trip_distance_km"
                },

                "avg_distance_km": {
                    "$avg": "$metrics.trip_distance_km"
                },

                "avg_duration_minutes": {
                    "$avg": "$metrics.trip_duration_minutes"
                },

                "avg_speed_kmh": {
                    "$avg": "$metrics.average_speed_kmh"
                },

                "avg_fare_per_km": {
                    "$avg": "$metrics.fare_per_km"
                }
            }
        },
        {
            "$project": {
                "_id": 0
            }
        }
    ]

    # ======================================
    # 3. Execute the aggregation
    # ======================================

    results = list(
        collection.aggregate(pipeline)
    )

    print("\n======================================")
    print(" MONGODB BUSINESS KPIs")
    print("======================================")

    for result in results:

        for key, value in result.items():

            if isinstance(value, float):
                print(f"{key}: {value:.2f}")

            else:
                print(f"{key}: {value}")

    print("\nBUSINESS KPI ANALYSIS COMPLETED")

finally:

    client.close()

    print("MongoDB connection closed.")