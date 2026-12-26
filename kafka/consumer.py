import json
from confluent_kafka import Consumer, KafkaException

# 1. Kafka consumer configuration
consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "taxi-consumer-group",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": True
})

# 2. Subscribe to the topic
TOPIC = "taxi-trips-raw-2025"

consumer.subscribe([TOPIC])

count = 0

print("===== TAXI CONSUMER STARTED =====")
print(f"Listening to topic: {TOPIC}\n")

# 3. Continuously receive messages
try:
    while True:

        msg = consumer.poll(timeout=1.0)

        if msg is None:
            continue

        if msg.error():
            raise KafkaException(msg.error())

        # 4. Decode JSON message
        trip = json.loads(msg.value().decode("utf-8"))

        count += 1

        # 5. Display received trip
        print(f"\n===== TRIP RECEIVED #{count} =====")

        print(f"Partition: {msg.partition()}")
        print(f"Offset: {msg.offset()}")

        print(json.dumps(trip, indent=4))

except KeyboardInterrupt:
    print("\nConsumer stopped.")

finally:
    consumer.close()

    print(f"Total trips received: {count}")