import json
import os
import time

import psycopg2

from confluent_kafka import Consumer, KafkaException


# ==========================================
# 1. PostgreSQL configuration
# ==========================================

DB_CONFIG = {
    "host": "localhost",
    "port": 5433,
    "database": "taxi_db_2025",
    "user": "taxi_user",
    "password": os.environ["POSTGRES_PASSWORD"]
}


# ==========================================
# 2. Kafka configuration
# ==========================================

KAFKA_CONFIG = {
    "bootstrap.servers": "localhost:9092",
    "group.id": "postgis-test-group",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False
}

TOPIC = "taxi-trips-processed-2025"


# ==========================================
# 3. Connect to PostGIS
# ==========================================

connection = psycopg2.connect(**DB_CONFIG)
cursor = connection.cursor()

print("Connected to PostGIS successfully.")

cursor.execute("SELECT COUNT(*) FROM taxi_zones;")

zone_count = cursor.fetchone()[0]

print(f"Available geographical zones: {zone_count}")


# ==========================================
# 4. Connect to Kafka
# ==========================================

consumer = Consumer(KAFKA_CONFIG)

consumer.subscribe([TOPIC])

print(f"\nSubscribed to Kafka topic: {TOPIC}")
print("Waiting for processed taxi trips...\n")


# ==========================================
# 5. Read and verify processed messages
# ==========================================

message_count = 0

deadline = time.monotonic() + 30

try:

    while message_count < 3 and time.monotonic() < deadline:

        message = consumer.poll(1.0)

        if message is None:
            continue

        if message.error():
            raise KafkaException(message.error())

        trip = json.loads(
            message.value().decode("utf-8")
        )

        message_count += 1

        print(f"\n===== TRIP {message_count} =====")

        print(json.dumps(trip, indent=4))

        # Verify that both zones exist in PostGIS

        cursor.execute("""
            SELECT zone_id, zone_name, borough
            FROM taxi_zones
            WHERE zone_id IN (%s, %s);
        """, (
            trip["pickup_zone_id"],
            trip["dropoff_zone_id"]
        ))

        zones = cursor.fetchall()

        print("\nMatching geographical zones:")

        for zone in zones:
            print(zone)

    print(f"\nMessages received: {message_count}")

    if message_count == 3:
        print("CONNECTION TEST COMPLETED")
    else:
        print("TEST INCOMPLETE: fewer than 3 messages received.")


except KeyboardInterrupt:

    print("\nTest stopped.")


finally:

    consumer.close()
    cursor.close()
    connection.close()

    print("Connections closed.")