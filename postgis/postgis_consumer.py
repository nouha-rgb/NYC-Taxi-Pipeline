import json
import os

import psycopg2

from confluent_kafka import Consumer, KafkaException


# ==========================================
# 1. PostgreSQL configuration
# ==========================================

DB_CONFIG = {
    "host": "127.0.0.1",
    "port": 5433,
    "database": "taxi_db_2025",
    "user": "taxi_user",
    "password": os.environ["POSTGRES_PASSWORD"]
}


# ==========================================
# 2. Kafka configuration
# ==========================================

KAFKA_CONFIG = {
    "bootstrap.servers": "127.0.0.1:9092",
    "broker.address.family": "v4",
    "group.id": "postgis-storage-group-2025",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
    "enable.auto.offset.store": False
}

TOPIC = "taxi-trips-processed-2025"


# ==========================================
# 3. Define SQL insertion query
# ==========================================

INSERT_QUERY = """
INSERT INTO taxi_trips (

    trip_id,

    pickup_datetime,
    dropoff_datetime,

    pickup_zone_id,
    dropoff_zone_id,

    pickup_longitude,
    pickup_latitude,

    dropoff_longitude,
    dropoff_latitude,

    passenger_count,
    trip_distance_km,
    fare_amount,
    payment_type,
    status,

    trip_duration_minutes,
    average_speed_kmh,
    fare_per_km,

    pickup_hour,
    pickup_day,
    pickup_date,

    straight_line_distance_km,
    same_zone,

    pickup_geometry,
    dropoff_geometry,

    validation_status,

    source_partition,
    source_offset

)
VALUES (

    %(trip_id)s,

    %(pickup_datetime)s,
    %(dropoff_datetime)s,

    %(pickup_zone_id)s,
    %(dropoff_zone_id)s,

    %(pickup_longitude)s,
    %(pickup_latitude)s,

    %(dropoff_longitude)s,
    %(dropoff_latitude)s,

    %(passenger_count)s,
    %(trip_distance_km)s,
    %(fare_amount)s,
    %(payment_type)s,
    %(status)s,

    %(trip_duration_minutes)s,
    %(average_speed_kmh)s,
    %(fare_per_km)s,

    %(pickup_hour)s,
    %(pickup_day)s,
    %(pickup_date)s,

    %(straight_line_distance_km)s,
    %(same_zone)s,

    ST_GeomFromText(%(pickup_wkt)s, 4326),

    ST_GeomFromText(%(dropoff_wkt)s, 4326),

    %(validation_status)s,

    %(partition)s,
    %(offset)s

)

ON CONFLICT (trip_id)
DO NOTHING;
"""


# ==========================================
# 4. Initialize connections and counters
# ==========================================

connection = None
cursor = None
consumer = None

received_count = 0
inserted_count = 0
duplicate_count = 0


try:

    # ======================================
    # 5. Connect to PostGIS
    # ======================================

    connection = psycopg2.connect(**DB_CONFIG)

    cursor = connection.cursor()

    print("Connected to PostGIS successfully.")


    # ======================================
    # 6. Connect to Kafka
    # ======================================

    consumer = Consumer(KAFKA_CONFIG)

    consumer.subscribe([TOPIC])

    print("\n======================================")
    print(" POSTGIS STORAGE CONSUMER STARTED")
    print("======================================")

    print(f"\nListening to topic: {TOPIC}")

    print("Waiting for processed taxi trips...\n")


    # ======================================
    # 7. Continuous message consumption
    # ======================================

    while True:

        message = consumer.poll(1.0)

        if message is None:
            continue

        if message.error():
            raise KafkaException(message.error())


        # ==================================
        # 8. Deserialize JSON
        # ==================================

        trip = json.loads(
            message.value().decode("utf-8")
        )

        received_count += 1


        # ==================================
        # 9. Validate message status
        # ==================================

        if trip.get("validation_status") != "VALID":

            raise ValueError(
                f"Unexpected invalid trip: "
                f"{trip.get('trip_id')}"
            )


        # ==================================
        # 10. Insert trip into PostGIS
        # ==================================

        cursor.execute(
            INSERT_QUERY,
            trip
        )

        inserted = cursor.rowcount == 1


        # ==================================
        # 11. Commit database transaction
        # ==================================

        connection.commit()

        if inserted:

            inserted_count += 1

        else:

            duplicate_count += 1


        # ==================================
        # 12. Commit Kafka offset
        # ==================================

        committed_offsets = consumer.commit(
            message=message,
            asynchronous=False
        )

        for offset_info in committed_offsets or []:

            if offset_info.error is not None:

                raise KafkaException(
                    offset_info.error
                )


        # ==================================
        # 13. Display processing status
        # ==================================

        if inserted:

            print(
                f"[INSERTED] {trip['trip_id']} | "
                f"Partition: {message.partition()} | "
                f"Offset: {message.offset()}",
                flush=True
            )

        else:

            print(
                f"[DUPLICATE SKIPPED] "
                f"{trip['trip_id']}",
                flush=True
            )

        print(
            f"Received: {received_count} | "
            f"Inserted: {inserted_count} | "
            f"Duplicates: {duplicate_count}",
            flush=True
        )


# ==========================================
# 14. Handle application shutdown
# ==========================================

except KeyboardInterrupt:

    print("\nPostGIS consumer stopped.")


except Exception as error:

    if connection is not None:
        connection.rollback()

    print(f"\nERROR: {error}")

    print(
        "Consumer stopped without intentionally "
        "committing the failed message offset."
    )

    raise


# ==========================================
# 15. Close connections
# ==========================================

finally:

    if consumer is not None:
        consumer.close()

    if cursor is not None:
        cursor.close()

    if connection is not None:
        connection.close()

    print("\n======================================")
    print(" STORAGE CONSUMER SUMMARY")
    print("======================================")

    print(f"Received messages: {received_count}")
    print(f"Inserted trips: {inserted_count}")
    print(f"Skipped duplicates: {duplicate_count}")

    print("\nConnections closed.")