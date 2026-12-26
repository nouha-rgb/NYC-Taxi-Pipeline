import sys
import json
import time

from pathlib import Path

import pandas as pd
from confluent_kafka import Producer


# ==========================================
# 1. Project configuration
# ==========================================

ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(ROOT))

from data.prepare_messages import transform_trip

DATA_PATH = (
    ROOT / "data" / "raw"
    / "yellow_tripdata_2025-01.parquet"
)

TOPIC = "taxi-trips-raw-2025"

MAX_TRIPS = 1000

DELAY = 0.01


# ==========================================
# 2. Configure Kafka producer
# ==========================================

producer = Producer({
    "bootstrap.servers": "127.0.0.1:9092",
    "broker.address.family": "v4",
    "enable.idempotence": True,
    "acks": "all"
})

delivery_stats = {
    "success": 0,
    "failed": 0
}


# ==========================================
# 3. Delivery callback
# ==========================================

def delivery_report(error, message):

    if error is not None:

        delivery_stats["failed"] += 1

        print(f"Delivery failed: {error}")

    else:

        delivery_stats["success"] += 1


# ==========================================
# 4. Load historical dataset
# ==========================================

print("Loading historical taxi dataset...")

df = pd.read_parquet(DATA_PATH)

print(f"Total historical records: {len(df):,}")


# ==========================================
# 5. Select new taxi trips
# ==========================================

# Avoid the earliest records used during
# our initial 40-message test.

eligible = df[
    (df["tpep_pickup_datetime"] >= "2025-01-01")
    & (df["tpep_pickup_datetime"] < "2025-02-01")
]

sample = eligible.sample(
    n=MAX_TRIPS,
    random_state=42
)

sample = sample.sort_values(
    "tpep_pickup_datetime"
)

print(f"Selected trips: {len(sample)}")


# ==========================================
# 6. Simulate streaming ingestion
# ==========================================

print("\n======================================")
print(" BULK TAXI PRODUCER STARTED")
print("======================================")

start_time = time.perf_counter()

sent_count = 0

for index, row in sample.iterrows():

    trip = transform_trip(row, int(index))

    producer.produce(
        TOPIC,
        key=trip["trip_id"],
        value=json.dumps(trip),
        callback=delivery_report
    )

    producer.poll(0)

    sent_count += 1

    if sent_count % 100 == 0:

        print(
            f"Queued: {sent_count}/{MAX_TRIPS} | "
            f"Delivered: {delivery_stats['success']}"
        )

    time.sleep(DELAY)


# ==========================================
# 7. Confirm message delivery
# ==========================================

remaining = producer.flush(30)

elapsed_time = time.perf_counter() - start_time

throughput = (
    delivery_stats["success"] / elapsed_time
)


# ==========================================
# 8. Display performance statistics
# ==========================================

print("\n======================================")
print(" BULK INGESTION RESULTS")
print("======================================")

print(f"Selected trips: {MAX_TRIPS}")
print(f"Delivered messages: {delivery_stats['success']}")
print(f"Failed messages: {delivery_stats['failed']}")
print(f"Pending messages: {remaining}")

print(f"Total ingestion time: {elapsed_time:.2f} seconds")

print(f"Producer throughput: {throughput:.2f} messages/second")

if (
    delivery_stats["success"] == MAX_TRIPS
    and remaining == 0
    and delivery_stats["failed"] == 0
):

    print("\nBULK INGESTION COMPLETED")

else:

    print("\nWARNING: Ingestion incomplete.")