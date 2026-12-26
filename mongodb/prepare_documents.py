from datetime import datetime, timezone


# ==========================================
# 1. Convert timestamps into BSON-compatible
#    Python datetime objects
# ==========================================

def parse_datetime(value):
    return datetime.fromisoformat(
        value.replace("Z", "+00:00")
    ).astimezone(timezone.utc)


# ==========================================
# 2. Transform Kafka message
# ==========================================

def transform_document(trip):

    document = {

        "_id": trip["trip_id"],
        "trip_id": trip["trip_id"],

        # Pickup information
        "pickup": {
            "datetime": parse_datetime(
                trip["pickup_datetime"]
            ),
            "zone_id": trip["pickup_zone_id"],

            "location": {
                "type": "Point",
                "coordinates": [
                    trip["pickup_longitude"],
                    trip["pickup_latitude"]
                ]
            },

            "hour": trip["pickup_hour"],
            "day": trip["pickup_day"],
            "date": trip["pickup_date"]
        },

        # Dropoff information
        "dropoff": {
            "datetime": parse_datetime(
                trip["dropoff_datetime"]
            ),
            "zone_id": trip["dropoff_zone_id"],

            "location": {
                "type": "Point",
                "coordinates": [
                    trip["dropoff_longitude"],
                    trip["dropoff_latitude"]
                ]
            }
        },

        # Trip metrics
        "metrics": {
            "passenger_count": trip["passenger_count"],
            "trip_distance_km": trip["trip_distance_km"],
            "fare_amount": trip["fare_amount"],
            "trip_duration_minutes":
                trip["trip_duration_minutes"],
            "average_speed_kmh":
                trip["average_speed_kmh"],
            "fare_per_km": trip["fare_per_km"],
            "straight_line_distance_km":
                trip["straight_line_distance_km"],
            "same_zone": trip["same_zone"]
        },

        # Payment and status
        "payment_type": trip["payment_type"],
        "status": trip["status"],
        "validation_status": trip["validation_status"],

        # Original Kafka message metadata
        "metadata": {
            "source_topic": "taxi-trips-raw-2025",
            "source_partition": trip["partition"],
            "source_offset": trip["offset"],
            "stored_at": datetime.now(timezone.utc)
        }
    }

    return document