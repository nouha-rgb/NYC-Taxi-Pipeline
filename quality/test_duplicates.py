import json
import time

from confluent_kafka import (
    Consumer,
    Producer,
    TopicPartition,
    KafkaException
)


# ==========================================
# 1. Configuration
# ==========================================

TOPIC = "taxi-trips-raw-2025"

TRIP_ID = "TLC_202501_2934401"

PARTITION = 1
OFFSET = 329

KAFKA_CONFIG = {
    "bootstrap.servers": "127.0.0.1:9092",
    "broker.address.family": "v4"
}


# ==========================================
# 2. Retrieve the existing trip
# ==========================================

consumer = Consumer({
    **KAFKA_CONFIG,
    "group.id": "duplicate-test-group-2025",
    "enable.auto.commit": False
})

trip_value = None

try:

    consumer.assign([
        TopicPartition(
            TOPIC,
            PARTITION,
            OFFSET
        )
    ])

    deadline = time.monotonic() + 30

    while time.monotonic() < deadline:

        message = consumer.poll(1.0)

        if message is None:
            continue

        if message.error():
            raise KafkaException(message.error())

        trip = json.loads(
            message.value().decode("utf-8")
        )

        if (
            message.offset() != OFFSET
            or trip["trip_id"] != TRIP_ID
        ):
            raise RuntimeError(
                "Unexpected taxi trip."
            )

        trip_value = message.value()

        print(f"Existing trip found: {TRIP_ID}")

        break

finally:

    consumer.close()

if trip_value is None:
    raise RuntimeError("Original trip not found.")


# ==========================================
# 3. Configure producer
# ==========================================

producer = Producer({
    **KAFKA_CONFIG,
    "enable.idempotence": True,
    "acks": "all"
})

delivery = {
    "success": False
}


# ==========================================
# 4. Delivery confirmation
# ==========================================

def delivery_report(error, message):

    if error is not None:

        print(f"Delivery failed: {error}")

    else:

        delivery["success"] = True

        print("Duplicate message delivered.")

        print(f"Partition: {message.partition()}")

        print(f"New offset: {message.offset()}")


# ==========================================
# 5. Send the same trip again
# ==========================================

print("\n======================================")
print(" DUPLICATE PREVENTION TEST")
print("======================================")

producer.produce(
    TOPIC,
    key=TRIP_ID,
    value=trip_value,
    callback=delivery_report
)

remaining = producer.flush(30)

if remaining == 0 and delivery["success"]:

    print("\nDUPLICATE MESSAGE SENT SUCCESSFULLY")

else:

    raise RuntimeError(
        "Duplicate delivery not confirmed."
    )