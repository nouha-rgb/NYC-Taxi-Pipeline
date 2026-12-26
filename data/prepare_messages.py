import pandas as pd
import json

# 1. Load geographical coordinates
coordinates = pd.read_csv(
    "data/geo/zone_coordinates.csv"
)

zone_map = coordinates.set_index(
    "LocationID"
).to_dict("index")

# 2. Payment type mapping
payment_types = {
    1: "card",
    2: "cash",
    3: "no_charge",
    4: "dispute",
    5: "unknown",
    6: "voided"
}


# 3. Convert dates from New York time to UTC
def format_datetime(value):
    if pd.isna(value):
        return None

    timestamp = pd.Timestamp(value)

    if timestamp.tzinfo is None:
        timestamp = timestamp.tz_localize(
            "America/New_York",
            ambiguous="NaT",
            nonexistent="NaT"
        )

    if pd.isna(timestamp):
        return None

    return timestamp.tz_convert("UTC").isoformat().replace(
        "+00:00", "Z"
    )


# 4. Transform a taxi trip into a JSON-ready message
def transform_trip(row, trip_index):

    pickup_id = int(row["PULocationID"])
    dropoff_id = int(row["DOLocationID"])

    pickup = zone_map.get(pickup_id, {})
    dropoff = zone_map.get(dropoff_id, {})

    message = {
        "trip_id": f"TLC_202501_{trip_index:07d}",

        "pickup_datetime": format_datetime(
            row["tpep_pickup_datetime"]
        ),

        "dropoff_datetime": format_datetime(
            row["tpep_dropoff_datetime"]
        ),

        "pickup_zone_id": pickup_id,
        "dropoff_zone_id": dropoff_id,

        "pickup_longitude": pickup.get("longitude"),
        "pickup_latitude": pickup.get("latitude"),

        "dropoff_longitude": dropoff.get("longitude"),
        "dropoff_latitude": dropoff.get("latitude"),

        "passenger_count": (
            int(row["passenger_count"])
            if pd.notna(row["passenger_count"])
            else None
        ),

        "trip_distance_km": round(
            float(row["trip_distance"]) * 1.609344, 2
        ),

        "fare_amount": float(row["fare_amount"]),

        "payment_type": payment_types.get(
            int(row["payment_type"]), "unknown"
        ),

        "status": "completed"
    }

    return message


# 5. Test the transformation
if __name__ == "__main__":

    df = pd.read_parquet(
        "data/raw/yellow_tripdata_2025-01.parquet"
    )

    print("\n===== FIRST JSON MESSAGE =====")

    message = transform_trip(df.iloc[0], 0)

    print(json.dumps(message, indent=4, allow_nan=False))