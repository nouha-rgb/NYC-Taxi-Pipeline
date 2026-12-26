import pandas as pd
import json
import time
import sys
from pathlib import Path
from confluent_kafka import Producer

# Access the existing transformation function
sys.path.insert(
    0, str(Path(__file__).resolve().parents[1])
)

from data.prepare_messages import transform_trip

# 1. Kafka configuration
producer = Producer({
    "bootstrap.servers": "localhost:9092",
    "client.id": "taxi-producer",
    "enable.idempotence": True
})

TOPIC = "taxi-trips-raw-2025"
MAX_TRIPS = 20
DELAY = 1


# 2. Confirm message delivery
def delivery_report(err, msg):
    if err is not None:
        print(f"Delivery failed: {err}")
    else:
        print(
            f"Delivered | "
            f"Partition: {msg.partition()} | "
            f"Offset: {msg.offset()}"
        )


# 3. Load historical taxi trips
df = pd.read_parquet(
    "data/raw/yellow_tripdata_2025-01.parquet"
)

# 4. Sort trips chronologically
df = df.sort_values("tpep_pickup_datetime")

# 5. Select a small sample
sample = df.iloc[20:40]

print("===== TAXI STREAMING STARTED =====")
print(f"Topic: {TOPIC}")
print(f"Number of trips: {MAX_TRIPS}")
print(f"Delay: {DELAY} second(s)\n")

# 6. Send trips progressively
try:
    for index, row in sample.iterrows():

        message = transform_trip(row, index)

        producer.produce(
            topic=TOPIC,
            key=message["trip_id"],
            value=json.dumps(
                message, allow_nan=False
            ),
            callback=delivery_report
        )

        producer.poll(0)

        print(f"Queued: {message['trip_id']}")

        time.sleep(DELAY)

except KeyboardInterrupt:
    print("\nStreaming interrupted.")

finally:
    remaining = producer.flush()

    print(f"Undelivered messages: {remaining}")
    print("\n===== PRODUCER FINISHED =====")