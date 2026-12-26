import json
import csv
import time
import os

from pathlib import Path
from collections import Counter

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

TOPIC = "taxi-trips-errors-2025"

PARTITION = 0

error_counts = Counter()

rejected_trips = []

multiple_errors = 0


# ==========================================
# 2. Kafka connection
# ==========================================

consumer = Consumer({
    "bootstrap.servers": os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS",
        "127.0.0.1:9092"
    ),
    "broker.address.family": "v4",
    "group.id": "error-analysis-group",
    "enable.auto.commit": False,
    "enable.partition.eof": True
})


try:

    # ======================================
    # 3. Retrieve topic offsets
    # ======================================

    partition = TopicPartition(
        TOPIC,
        PARTITION
    )

    low, high = consumer.get_watermark_offsets(
        partition,
        timeout=10
    )

    print("\n======================================")
    print(" TAXI DATA QUALITY ANALYSIS")
    print("======================================")

    print(f"\nTopic: {TOPIC}")
    print(f"Start offset: {low}")
    print(f"End offset: {high}")

    consumer.assign([
        TopicPartition(TOPIC, PARTITION, low)
    ])


    # ======================================
    # 4. Read rejected messages
    # ======================================

    last_progress = time.monotonic()

    finished = low >= high

    while not finished:

        if time.monotonic() - last_progress > 30:
            raise TimeoutError(
                "Reading rejected messages timed out."
            )

        message = consumer.poll(1.0)

        if message is None:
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

        trip = json.loads(
            message.value().decode("utf-8")
        )

        trip_id = trip.get("trip_id")

        error_reason = (
            trip.get("error_reason") or ""
        )

        reasons = {
            reason.strip()
            for reason in error_reason.split(";")
            if reason.strip()
        }

        error_counts.update(reasons)

        if len(reasons) > 1:
            multiple_errors += 1

        rejected_trips.append({
            "trip_id": trip_id,
            "error_reason": error_reason,
            "partition": message.partition(),
            "offset": message.offset()
        })

        print(
            f"[REJECTED] {trip_id} | "
            f"{error_reason}"
        )

        last_progress = time.monotonic()

        if message.offset() + 1 >= high:
            finished = True


    # ======================================
    # 5. Calculate error statistics
    # ======================================

    total_rejected = len(rejected_trips)

    total_violations = sum(error_counts.values())

    print("\n======================================")
    print(" ERROR ANALYSIS RESULTS")
    print("======================================")

    print(f"\nTotal rejected trips: {total_rejected}")

    print(
        f"Trips with multiple errors: "
        f"{multiple_errors}"
    )

    print(
        f"Total validation violations: "
        f"{total_violations}"
    )


    # ======================================
    # 6. Error distribution
    # ======================================

    print("\n===== ERROR DISTRIBUTION =====")

    distribution = []

    for reason, count in error_counts.most_common():

        percentage = (
            count / total_rejected * 100
            if total_rejected else 0
        )

        distribution.append({
            "error_type": reason,
            "count": count,
            "percentage": round(percentage, 2)
        })

        print(
            f"{reason}: {count} trips "
            f"({percentage:.2f}%)"
        )


    # ======================================
    # 7. Export error distribution
    # ======================================

    distribution_path = (
        REPORT_DIR / "error_distribution.csv"
    )

    with open(
        distribution_path,
        "w",
        newline="",
        encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=[
                "error_type",
                "count",
                "percentage"
            ]
        )

        writer.writeheader()
        writer.writerows(distribution)


    # ======================================
    # 8. Export rejected trips
    # ======================================

    rejected_path = (
        REPORT_DIR / "rejected_trips.csv"
    )

    with open(
        rejected_path,
        "w",
        newline="",
        encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=[
                "trip_id",
                "error_reason",
                "partition",
                "offset"
            ]
        )

        writer.writeheader()
        writer.writerows(rejected_trips)

    print("\n===== REPORTS GENERATED =====")

    print(f"Error distribution: {distribution_path}")

    print(f"Rejected trips: {rejected_path}")

    print("\nERROR ANALYSIS COMPLETED")


finally:

    consumer.close()

    print("\nKafka connection closed.")