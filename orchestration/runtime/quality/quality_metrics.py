import csv
import os
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition


# ==========================================
# 1. Configuration
# ==========================================

ROOT = Path(__file__).resolve().parents[1]

REPORT_DIR = ROOT / "reports"
REPORT_DIR.mkdir(parents=True, exist_ok=True)

TOPICS = {
    "raw": "taxi-trips-raw-2025",
    "clean": "taxi-trips-clean-2025",
    "processed": "taxi-trips-processed-2025",
    "errors": "taxi-trips-errors-2025"
}


# ==========================================
# 2. Kafka connection
# ==========================================

consumer = Consumer({
    "bootstrap.servers": os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS",
        "127.0.0.1:9092"
    ),
    "broker.address.family": "v4",
    "group.id": "quality-metrics-group",
    "enable.auto.commit": False
})


# ==========================================
# 3. Count messages in each topic
# ==========================================

def count_messages(topic):

    metadata = consumer.list_topics(timeout=10)

    if topic not in metadata.topics:
        raise RuntimeError(f"Topic not found: {topic}")

    topic_metadata = metadata.topics[topic]

    if topic_metadata.error is not None:
        raise RuntimeError(str(topic_metadata.error))

    total = 0

    for partition_id in topic_metadata.partitions:

        partition = TopicPartition(
            topic, partition_id
        )

        low, high = consumer.get_watermark_offsets(
            partition,
            timeout=10
        )

        total += high - low

    return total


try:

    # ======================================
    # 4. Retrieve message counts
    # ======================================

    raw = count_messages(TOPICS["raw"])

    clean = count_messages(TOPICS["clean"])

    processed = count_messages(TOPICS["processed"])

    errors = count_messages(TOPICS["errors"])


    # ======================================
    # 5. Calculate quality indicators
    # ======================================

    acceptance_rate = (
        clean / raw * 100 if raw else 0
    )

    rejection_rate = (
        errors / raw * 100 if raw else 0
    )

    enrichment_rate = (
        processed / clean * 100 if clean else 0
    )


    # ======================================
    # 6. Consistency checks
    # ======================================

    raw_consistency = raw == clean + errors

    processed_consistency = clean == processed


    # ======================================
    # 7. Display results
    # ======================================

    print("\n======================================")
    print(" DATA QUALITY INDICATORS")
    print("======================================")

    print(f"Raw messages: {raw}")
    print(f"Clean messages: {clean}")
    print(f"Processed messages: {processed}")
    print(f"Rejected messages: {errors}")

    print(f"\nAcceptance rate: {acceptance_rate:.2f}%")
    print(f"Rejection rate: {rejection_rate:.2f}%")
    print(f"Enrichment rate: {enrichment_rate:.2f}%")

    print("\n===== CONSISTENCY CHECKS =====")

    print(
        "Raw = Clean + Errors:",
        "PASSED" if raw_consistency else "FAILED"
    )

    print(
        "Clean = Processed:",
        "PASSED" if processed_consistency else "FAILED"
    )


    # ======================================
    # 8. Export the report
    # ======================================

    report_path = REPORT_DIR / "quality_metrics.csv"

    metrics = [
        ("raw_messages", raw),
        ("clean_messages", clean),
        ("processed_messages", processed),
        ("rejected_messages", errors),
        ("acceptance_rate", round(acceptance_rate, 2)),
        ("rejection_rate", round(rejection_rate, 2)),
        ("enrichment_rate", round(enrichment_rate, 2)),
        ("raw_consistency", raw_consistency),
        ("processed_consistency", processed_consistency)
    ]

    with open(
        report_path,
        "w",
        newline="",
        encoding="utf-8"
    ) as file:

        writer = csv.writer(file)

        writer.writerow(["metric", "value"])

        writer.writerows(metrics)

    print(f"\nReport saved: {report_path}")

    if not raw_consistency or not processed_consistency:
        raise RuntimeError("Data quality consistency failed.")

    print("\nQUALITY ANALYSIS COMPLETED")


finally:

    consumer.close()

    print("\nKafka connection closed.")