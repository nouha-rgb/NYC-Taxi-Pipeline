import os
import time
from pathlib import Path
from statistics import median

import pandas as pd
import psycopg2
from pymongo import MongoClient


# ==========================================
# 1. Configuration
# ==========================================

ROOT = Path(__file__).resolve().parents[1]

REPORT_DIR = ROOT / "reports"
REPORT_DIR.mkdir(parents=True, exist_ok=True)

ZONE_ID = 161
REPETITIONS = 20

results = []
matched_ids = {}

connection = None
client = None


# ==========================================
# 2. Performance measurement function
# ==========================================

def benchmark(query_function):

    # Warm-up execution
    records = query_function()

    durations = []

    for _ in range(REPETITIONS):

        start = time.perf_counter()

        records = query_function()

        elapsed = (
            time.perf_counter() - start
        ) * 1000

        durations.append(elapsed)

    return {
        "matching_trips": len(records),
        "avg_time_ms": sum(durations) / len(durations),
        "median_time_ms": median(durations),
        "min_time_ms": min(durations),
        "max_time_ms": max(durations)
    }, set(records)


try:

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

    connection.autocommit = True

    cursor = connection.cursor()

    cursor.execute("ANALYZE taxi_trips;")

    sql_query = """
        SELECT trip_id
        FROM taxi_trips
        WHERE pickup_zone_id = %s
    """

    def postgis_query():

        cursor.execute(sql_query, (ZONE_ID,))

        return [
            row[0] for row in cursor.fetchall()
        ]


    # ======================================
    # 4. Benchmark PostGIS without index
    # ======================================

    print("\n===== POSTGIS WITHOUT INDEX =====")

    cursor.execute("SET enable_seqscan = on;")
    cursor.execute("SET enable_indexscan = off;")
    cursor.execute("SET enable_indexonlyscan = off;")
    cursor.execute("SET enable_bitmapscan = off;")

    cursor.execute(
        "EXPLAIN (ANALYZE, BUFFERS) " + sql_query,
        (ZONE_ID,)
    )

    for row in cursor.fetchall():
        print(row[0])

    metrics, ids = benchmark(postgis_query)

    matched_ids["postgis_without"] = ids

    results.append({
        "database": "PostGIS",
        "mode": "Without index",
        **metrics
    })


    # ======================================
    # 5. Benchmark PostGIS with index
    # ======================================

    print("\n===== POSTGIS WITH INDEX =====")

    cursor.execute("SET enable_seqscan = off;")
    cursor.execute("SET enable_indexscan = on;")
    cursor.execute("SET enable_indexonlyscan = on;")
    cursor.execute("SET enable_bitmapscan = on;")

    cursor.execute(
        "EXPLAIN (ANALYZE, BUFFERS) " + sql_query,
        (ZONE_ID,)
    )

    for row in cursor.fetchall():
        print(row[0])

    metrics, ids = benchmark(postgis_query)

    matched_ids["postgis_with"] = ids

    results.append({
        "database": "PostGIS",
        "mode": "With index",
        **metrics
    })

    cursor.execute("RESET ALL;")


    # ======================================
    # 6. Connect to MongoDB
    # ======================================

    client = MongoClient(
        host="127.0.0.1",
        port=27017,
        username="taxi_admin",
        password=os.environ["MONGO_PASSWORD"],
        authSource="admin",
        serverSelectionTimeoutMS=5000
    )

    client.admin.command("ping")

    collection = client["taxi_db_2025"]["taxi_trips"]

    query = {"pickup.zone_id": ZONE_ID}

    projection = {
        "_id": 0,
        "trip_id": 1
    }


    # ======================================
    # 7. Benchmark MongoDB without index
    # ======================================

    print("\n===== MONGODB WITHOUT INDEX =====")

    def mongodb_without_index():

        documents = collection.find(
            query, projection
        ).hint([("$natural", 1)])

        return [
            doc["trip_id"] for doc in documents
        ]

    explanation = collection.find(
        query, projection
    ).hint([("$natural", 1)]).explain()

    stats = explanation["executionStats"]

    print(
        "Documents examined:",
        stats["totalDocsExamined"]
    )

    metrics, ids = benchmark(
        mongodb_without_index
    )

    matched_ids["mongodb_without"] = ids

    results.append({
        "database": "MongoDB",
        "mode": "Without index",
        **metrics
    })


    # ======================================
    # 8. Benchmark MongoDB with index
    # ======================================

    print("\n===== MONGODB WITH INDEX =====")

    def mongodb_with_index():

        documents = collection.find(
            query, projection
        ).hint("idx_pickup_zone")

        return [
            doc["trip_id"] for doc in documents
        ]

    explanation = collection.find(
        query, projection
    ).hint("idx_pickup_zone").explain()

    stats = explanation["executionStats"]

    print(
        "Documents examined:",
        stats["totalDocsExamined"]
    )

    print(
        "Index keys examined:",
        stats["totalKeysExamined"]
    )

    metrics, ids = benchmark(
        mongodb_with_index
    )

    matched_ids["mongodb_with"] = ids

    results.append({
        "database": "MongoDB",
        "mode": "With index",
        **metrics
    })


    # ======================================
    # 9. Verify query consistency
    # ======================================

    reference = matched_ids["postgis_without"]

    consistent = all(
        ids == reference
        for ids in matched_ids.values()
    )

    print("\n===== QUERY CONSISTENCY =====")

    print("Matching trip IDs:", len(reference))

    print(
        "Consistency:",
        "PASSED" if consistent else "FAILED"
    )


    # ======================================
    # 10. Display benchmark results
    # ======================================

    df = pd.DataFrame(results)

    print("\n===== QUERY PERFORMANCE =====")

    print(df.round(4).to_string(index=False))


    # ======================================
    # 11. Calculate index speedup
    # ======================================

    print("\n===== INDEX SPEEDUP =====")

    for database in ["PostGIS", "MongoDB"]:

        subset = df[df["database"] == database]

        without_index = subset.loc[
            subset["mode"] == "Without index",
            "median_time_ms"
        ].iloc[0]

        with_index = subset.loc[
            subset["mode"] == "With index",
            "median_time_ms"
        ].iloc[0]

        speedup = without_index / with_index

        print(f"{database}: {speedup:.2f}x")


    # ======================================
    # 12. Export results
    # ======================================

    report_path = REPORT_DIR / "query_benchmark.csv"

    df.round(4).to_csv(
        report_path,
        index=False
    )

    print(f"\nReport saved: {report_path}")

    print("\nBENCHMARK COMPLETED")


finally:

    if connection is not None:
        connection.close()

    if client is not None:
        client.close()

    print("\nAll connections closed.")