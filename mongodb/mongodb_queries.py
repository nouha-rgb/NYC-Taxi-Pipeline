import os
from pathlib import Path
from pprint import pprint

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


# ==========================================
# 2. Prepare report directory
# ==========================================

ROOT = Path(__file__).resolve().parents[1]

REPORT_DIR = ROOT / "reports"

REPORT_DIR.mkdir(parents=True, exist_ok=True)


try:

    client.admin.command("ping")

    db = client["taxi_db_2025"]

    collection = db["taxi_trips"]

    print("Connected to MongoDB successfully.")

    total = collection.count_documents({})

    print(f"Available documents: {total}")

    if total == 0:
        raise RuntimeError(
            "No taxi documents found. "
            "Start mongodb_consumer.py first."
        )


    # ======================================
    # Q1. General taxi trip statistics
    # ======================================

    print("\n===== Q1: GENERAL STATISTICS =====")

    pipeline = [
        {
            "$group": {
                "_id": None,

                "total_trips": {"$sum": 1},

                "avg_distance_km": {
                    "$avg": "$metrics.trip_distance_km"
                },

                "avg_duration_minutes": {
                    "$avg": "$metrics.trip_duration_minutes"
                },

                "avg_fare": {
                    "$avg": "$metrics.fare_amount"
                },

                "total_fares": {
                    "$sum": "$metrics.fare_amount"
                },

                "avg_speed_kmh": {
                    "$avg": "$metrics.average_speed_kmh"
                }
            }
        },
        {
            "$project": {
                "_id": 0,
                "total_trips": 1,

                "avg_distance_km": {
                    "$round": ["$avg_distance_km", 2]
                },

                "avg_duration_minutes": {
                    "$round": ["$avg_duration_minutes", 2]
                },

                "avg_fare": {
                    "$round": ["$avg_fare", 2]
                },

                "total_fares": {
                    "$round": ["$total_fares", 2]
                },

                "avg_speed_kmh": {
                    "$round": ["$avg_speed_kmh", 2]
                }
            }
        }
    ]

    for result in collection.aggregate(pipeline):
        pprint(result)


    # ======================================
    # Q2. Top 5 pickup zones
    # ======================================

    print("\n===== Q2: TOP PICKUP ZONES =====")

    pipeline = [
        {
            "$group": {
                "_id": "$pickup.zone_id",
                "total_pickups": {"$sum": 1}
            }
        },
        {
            "$sort": {
                "total_pickups": -1,
                "_id": 1
            }
        },
        {
            "$limit": 5
        }
    ]

    for result in collection.aggregate(pipeline):

        print(
            f"Zone: {result['_id']} | "
            f"Pickups: {result['total_pickups']}"
        )


    # ======================================
    # Q3. Trips starting in Midtown Center
    # ======================================

    print("\n===== Q3: MIDTOWN CENTER =====")

    query = {
        "pickup.zone_id": 161
    }

    projection = {
        "_id": 0,
        "trip_id": 1,
        "pickup.zone_id": 1,
        "metrics.trip_distance_km": 1,
        "metrics.fare_amount": 1
    }

    results = list(
        collection.find(query, projection)
    )

    for result in results:
        pprint(result)

    print(f"Matching trips: {len(results)}")


    # ======================================
    # Q4. Pickups within 1 km
    # ======================================

    print("\n===== Q4: GEOGRAPHICAL SEARCH =====")

    geo_pipeline = [
        {
            "$geoNear": {

                "near": {
                    "type": "Point",
                    "coordinates": [
                        -73.9774,
                        40.7582
                    ]
                },

                "key": "pickup.location",

                "distanceField": "distance_meters",

                "maxDistance": 1000,

                "spherical": True
            }
        },
        {
            "$project": {

                "_id": 0,

                "trip_id": 1,

                "pickup_zone_id": "$pickup.zone_id",

                "fare_amount": "$metrics.fare_amount",

                "distance_meters": {
                    "$round": ["$distance_meters", 2]
                }
            }
        }
    ]

    results = list(
        collection.aggregate(geo_pipeline)
    )

    for result in results:
        pprint(result)

    print(f"Trips within 1 km: {len(results)}")


    # ======================================
    # Q5. Geographical query execution plan
    # ======================================

    print("\n===== Q5: QUERY EXECUTION PLAN =====")

    explanation = db.command(
        "explain",
        {
            "aggregate": collection.name,
            "pipeline": geo_pipeline,
            "cursor": {}
        },
        verbosity="executionStats"
    )


    # ======================================
    # Save full execution plan to a file
    # ======================================

    plan_path = REPORT_DIR / "mongodb_execution_plan.txt"

    with open(plan_path, "w", encoding="utf-8") as file:
        pprint(explanation, stream=file)

    print("Full execution plan saved successfully.")

    print(f"File: {plan_path}")


    # ======================================
    # Display only important statistics
    # ======================================

    for stage in explanation.get("stages", []):

        if "$geoNearCursor" in stage:

            geo_cursor = stage["$geoNearCursor"]

            stats = geo_cursor.get(
                "executionStats", {}
            )

            planner = geo_cursor.get(
                "queryPlanner", {}
            )

            winning_plan = planner.get(
                "winningPlan", {}
            )

            print("\nGeographical execution statistics:")

            print(
                f"Execution stage: "
                f"{winning_plan.get('stage', 'N/A')}"
            )

            print(
                f"Index used: "
                f"{winning_plan.get('indexName', 'N/A')}"
            )

            print(
                f"Documents returned: "
                f"{stats.get('nReturned', 'N/A')}"
            )

            print(
                f"Documents examined: "
                f"{stats.get('totalDocsExamined', 'N/A')}"
            )

            print(
                f"Index keys examined: "
                f"{stats.get('totalKeysExamined', 'N/A')}"
            )

            print(
                f"Execution time: "
                f"{stats.get('executionTimeMillis', 'N/A')} ms"
            )


    print("\n======================================")
    print(" MONGODB QUERY TESTING COMPLETED")
    print("======================================")


finally:

    client.close()

    print("\nMongoDB connection closed.")