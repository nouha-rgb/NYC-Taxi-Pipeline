import json
import os

from pymongo import MongoClient
from pymongo.write_concern import WriteConcern

from confluent_kafka import Consumer, KafkaException

from prepare_documents import transform_document


# ==========================================
# 1. MongoDB configuration
# ==========================================

MONGO_CONFIG = {
    "host": "127.0.0.1",
    "port": 27017,
    "username": "taxi_admin",
    "password": os.environ["MONGO_PASSWORD"],
    "authSource": "admin",
    "serverSelectionTimeoutMS": 5000
}


# ==========================================
# 2. Kafka configuration
# ==========================================

KAFKA_CONFIG = {
    "bootstrap.servers": "127.0.0.1:9092",
    "broker.address.family": "v4",
    "group.id": "mongodb-storage-group-2025",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
    "enable.auto.offset.store": False
}

TOPIC = "taxi-trips-processed-2025"


# ==========================================
# 3. Initialize connections and counters
# ==========================================

client = None
consumer = None

received_count = 0
inserted_count = 0
duplicate_count = 0


try:

    # ======================================
    # 4. Connect to MongoDB
    # ======================================

    client = MongoClient(**MONGO_CONFIG)

    client.admin.command("ping")

    db = client["taxi_db_2025"]

    collection = db.get_collection(
        "taxi_trips",
        write_concern=WriteConcern(w=1, j=True)
    )

    print("Connected to MongoDB successfully.")


    # ======================================
    # 5. Connect to Kafka
    # ======================================

    consumer = Consumer(KAFKA_CONFIG)

    consumer.subscribe([TOPIC])

    print("\n======================================")
    print(" MONGODB STORAGE CONSUMER STARTED")
    print("======================================")

    print(f"\nListening to topic: {TOPIC}")
    print("Waiting for processed taxi trips...\n")


    # ======================================
    # 6. Continuous consumption
    # ======================================

    while True:

        message = consumer.poll(1.0)

        if message is None:
            continue

        if message.error():
            raise KafkaException(message.error())


        # ==================================
        # 7. Deserialize Kafka message
        # ==================================

        trip = json.loads(
            message.value().decode("utf-8")
        )

        received_count += 1


        # ==================================
        # 8. Verify validation status
        # ==================================

        if trip.get("validation_status") != "VALID":

            raise ValueError(
                f"Unexpected invalid trip: "
                f"{trip.get('trip_id')}"
            )


        # ==================================
        # 9. Transform into MongoDB document
        # ==================================

        document = transform_document(trip)


        # ==================================
        # 10. Insert document without duplicates
        # ==================================

        result = collection.update_one(
            {"_id": document["_id"]},

            {"$setOnInsert": document},

            upsert=True
        )

        if not result.acknowledged:
            raise RuntimeError(
                "MongoDB write was not acknowledged."
            )

        inserted = result.upserted_id is not None

        if inserted:

            inserted_count += 1

        else:

            duplicate_count += 1


        # ==================================
        # 11. Commit Kafka offset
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
        # 12. Display processing results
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
# 13. Handle application shutdown
# ==========================================

except KeyboardInterrupt:

    print("\nMongoDB consumer stopped.")


except Exception as error:

    print(f"\nERROR: {error}")

    print(
        "Consumer stopped without intentionally "
        "committing the failed message offset."
    )

    raise


# ==========================================
# 14. Close connections
# ==========================================

finally:

    if consumer is not None:
        consumer.close()

    if client is not None:
        client.close()

    print("\n======================================")
    print(" MONGODB STORAGE SUMMARY")
    print("======================================")

    print(f"Received messages: {received_count}")
    print(f"Inserted documents: {inserted_count}")
    print(f"Skipped duplicates: {duplicate_count}")

    print("\nConnections closed.")