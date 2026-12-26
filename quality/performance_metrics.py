import os
import json
import time
from pathlib import Path

import pandas as pd
import psycopg2

from pymongo import MongoClient

from confluent_kafka import (
    Consumer,
    TopicPartition,
    KafkaError,
    KafkaException
)


# ==========================================
# 1. Configuration
# ==========================================

ROOT = Path(__file__).resolve().parents[1]

REPORT_DIR = ROOT / "reports"
REPORT_DIR.mkdir(parents=True, exist_ok=True)

TOPIC = "taxi-trips-raw-2025"

# Include all January 2025 messages
INITIAL_OFFSETS = {
    0: 0,
    1: 0,
    2: 0
}

consumer = Consumer({
    "bootstrap.servers": "127.0.0.1:9092",
    "broker.address.family": "v4",
    "group.id": "performance-analysis-group-2025",
    "enable.auto.commit": False,
    "enable.partition.eof": True
})

connection = None
client = None

raw_timestamps = {}
raw_trip_ids = {}


try:

    # ======================================
    # 2. Retrieve Kafka message timestamps
    # ======================================

    print("Reading Kafka timestamps...")

    for partition_id, initial_offset in INITIAL_OFFSETS.items():

        partition = TopicPartition(
            TOPIC, partition_id
        )

        low, high = consumer.get_watermark_offsets(
            partition, timeout=10
        )

        start = max(low, initial_offset)

        if start >= high:
            continue

        consumer.assign([
            TopicPartition(
                TOPIC, partition_id, start
            )
        ])

        last_progress = time.monotonic()

        while True:

            message = consumer.poll(1.0)

            if message is None:

                if time.monotonic() - last_progress > 30:
                    raise TimeoutError(
                        "Kafka timestamp reading incomplete."
                    )

                continue

            if message.error():

                if (
                    message.error().code()
                    == KafkaError._PARTITION_EOF
                ):
                    if message.offset() >= high:
                        break

                    continue

                raise KafkaException(message.error())

            if message.offset() >= high:
                break

            timestamp_type, timestamp_ms = (
                message.timestamp()
            )

            if timestamp_ms >= 0:

                key = (
                    message.partition(),
                    message.offset()
                )

                trip = json.loads(
                    message.value().decode("utf-8")
                )

                raw_timestamps[key] = timestamp_ms / 1000

                raw_trip_ids[key] = trip["trip_id"]

            last_progress = time.monotonic()

            if message.offset() + 1 >= high:
                break

    print(
        f"Kafka timestamps retrieved: "
        f"{len(raw_timestamps)}"
    )


    # ======================================
    # 3. Connect to PostGIS
    # ======================================

    connection = psycopg2.connect(
        host="127.0.0.1",
        port=5433,
        database="taxi_db_2025",
        user="taxi_user",
        password=os.environ["POSTGRES_PASSWORD"]
    )

    postgis_latency = {}

    with connection.cursor() as cursor:

        cursor.execute("""
            SELECT
                trip_id,
                source_partition,
                source_offset,
                inserted_at
            FROM taxi_trips;
        """)

        for trip_id, partition, offset, inserted_at in cursor:

            key = (partition, offset)

            if key in raw_timestamps:

                if raw_trip_ids[key] != trip_id:
                    raise RuntimeError(
                        f"PostGIS source offset mismatch: {trip_id}"
                    )

                latency = (
                    inserted_at.timestamp()
                    - raw_timestamps[key]
                ) * 1000

                postgis_latency[trip_id] = latency

    print("PostGIS timestamps retrieved.")


    # ======================================
    # 4. Connect to MongoDB
    # ======================================

    client = MongoClient(
        host="127.0.0.1",
        port=27017,
        username="taxi_admin",
        password=os.environ["MONGO_PASSWORD"],
        authSource="admin",
        tz_aware=True,
        serverSelectionTimeoutMS=5000
    )

    client.admin.command("ping")

    collection = client["taxi_db_2025"]["taxi_trips"]

    mongodb_latency = {}

    for document in collection.find(
        {},
        {"trip_id": 1, "metadata": 1}
    ):

        metadata = document["metadata"]

        trip_id = document["trip_id"]

        key = (
            metadata["source_partition"],
            metadata["source_offset"]
        )

        if key in raw_timestamps:

            if raw_trip_ids[key] != trip_id:
                raise RuntimeError(
                    f"MongoDB source offset mismatch: {trip_id}"
                )

            latency = (
                metadata["stored_at"].timestamp()
                - raw_timestamps[key]
            ) * 1000

            mongodb_latency[trip_id] = latency

    print("MongoDB timestamps retrieved.")


    # ======================================
    # 5. Match trips across both databases
    # ======================================

    common_ids = (
        set(postgis_latency)
        & set(mongodb_latency)
    )

    rows = []

    for trip_id in sorted(common_ids):

        rows.append({
            "trip_id": trip_id,
            "postgis_latency_ms":
                postgis_latency[trip_id],
            "mongodb_latency_ms":
                mongodb_latency[trip_id]
        })

    df = pd.DataFrame(rows)

    if df.empty:
        raise RuntimeError(
            "No matching latency records found."
        )

    print(f"\nMatching trips: {len(df)}")

    if (
        (df["postgis_latency_ms"] < 0).any()
        or (df["mongodb_latency_ms"] < 0).any()
    ):
        raise RuntimeError(
            "Negative latency detected. "
            "Check system clock synchronization "
            "and duplicate message metadata."
        )


    # ======================================
    # 6. Calculate latency indicators
    # ======================================

    print("\n======================================")
    print(" PIPELINE PERFORMANCE METRICS")
    print("======================================")

    summaries = []

    for database, column in [
        ("PostGIS", "postgis_latency_ms"),
        ("MongoDB", "mongodb_latency_ms")
    ]:

        values = df[column]

        metrics = {
            "database": database,
            "measured_trips": len(values),
            "min_latency_ms": values.min(),
            "avg_latency_ms": values.mean(),
            "median_latency_ms": values.median(),
            "p95_latency_ms": values.quantile(0.95),
            "max_latency_ms": values.max()
        }

        summaries.append(metrics)

        print(f"\n===== {database.upper()} =====")

        print(f"Measured trips: {len(values)}")

        print(f"Minimum latency: {values.min():.2f} ms")

        print(f"Average latency: {values.mean():.2f} ms")

        print(f"Median latency: {values.median():.2f} ms")

        print(
            f"P95 latency: "
            f"{values.quantile(0.95):.2f} ms"
        )

        print(f"Maximum latency: {values.max():.2f} ms")


    # ======================================
    # 7. Export performance reports
    # ======================================

    df.round(2).to_csv(
        REPORT_DIR / "trip_latency.csv",
        index=False
    )

    pd.DataFrame(summaries).round(2).to_csv(
        REPORT_DIR / "performance_metrics.csv",
        index=False
    )

    print("\nPerformance reports generated.")

    print(
        f"Trip latency report: "
        f"{REPORT_DIR / 'trip_latency.csv'}"
    )

    print(
        f"Performance summary: "
        f"{REPORT_DIR / 'performance_metrics.csv'}"
    )

    print("\nPERFORMANCE ANALYSIS COMPLETED")


finally:

    consumer.close()

    if connection is not None:
        connection.close()

    if client is not None:
        client.close()

    print("\nAll connections closed.")