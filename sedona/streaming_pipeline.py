from sedona.spark import SedonaContext

from pyspark.sql.functions import (
    col, from_json, when, lit,
    concat_ws, isnan,
    round as spark_round,
    hour, date_format, to_date,
    from_utc_timestamp, expr,
    struct, to_json, coalesce
)

from pyspark.sql.types import (
    StructType, StructField, StringType,
    IntegerType, DoubleType, TimestampType
)


# ==========================================
# 1. Initialize Spark and Sedona
# ==========================================

config = (
    SedonaContext.builder()
    .appName("NYC Taxi - Streaming Pipeline")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "3")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark = SedonaContext.create(config)
spark.sparkContext.setLogLevel("ERROR")

KAFKA_SERVER = "kafka:29092"

RAW_TOPIC = "taxi-trips-raw-2025"
CLEAN_TOPIC = "taxi-trips-clean-2025"
PROCESSED_TOPIC = "taxi-trips-processed-2025"
ERROR_TOPIC = "taxi-trips-errors-2025"

CHECKPOINT = "/workspace/data/checkpoints/taxi_pipeline_2025"


# ==========================================
# 2. Define JSON schema
# ==========================================

schema = StructType([
    StructField("trip_id", StringType()),
    StructField("pickup_datetime", TimestampType()),
    StructField("dropoff_datetime", TimestampType()),
    StructField("pickup_zone_id", IntegerType()),
    StructField("dropoff_zone_id", IntegerType()),
    StructField("pickup_longitude", DoubleType()),
    StructField("pickup_latitude", DoubleType()),
    StructField("dropoff_longitude", DoubleType()),
    StructField("dropoff_latitude", DoubleType()),
    StructField("passenger_count", IntegerType()),
    StructField("trip_distance_km", DoubleType()),
    StructField("fare_amount", DoubleType()),
    StructField("payment_type", StringType()),
    StructField("status", StringType())
])


# ==========================================
# 3. Read Kafka streaming data
# ==========================================

kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_SERVER)
    .option("subscribe", RAW_TOPIC)
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", 1000)
    .load()
)


# ==========================================
# 4. Parse JSON messages
# ==========================================

parsed_df = kafka_df.select(
    from_json(
        col("value").cast("string"),
        schema
    ).alias("data"),

    col("value").cast("string").alias("raw_message"),
    col("partition"),
    col("offset")
)

trips_df = parsed_df.select(
    "data.*",
    "raw_message",
    "partition",
    "offset"
)


# ==========================================
# 5. Define valid date range
# ==========================================

start_date = lit(
    "2025-01-01 05:00:00"
).cast("timestamp")

end_date = lit(
    "2025-02-01 05:00:00"
).cast("timestamp")


# ==========================================
# 6. Validate geographical coordinates
# ==========================================

invalid_coordinates = (
    col("pickup_longitude").isNull()
    | col("pickup_latitude").isNull()
    | col("dropoff_longitude").isNull()
    | col("dropoff_latitude").isNull()

    | isnan(col("pickup_longitude"))
    | isnan(col("pickup_latitude"))
    | isnan(col("dropoff_longitude"))
    | isnan(col("dropoff_latitude"))

    | ~col("pickup_longitude").between(-180, 180)
    | ~col("dropoff_longitude").between(-180, 180)
    | ~col("pickup_latitude").between(-90, 90)
    | ~col("dropoff_latitude").between(-90, 90)
)


# ==========================================
# 7. Apply validation rules
# ==========================================

validated_df = trips_df.withColumn(
    "error_reason",
    concat_ws(
        "; ",

        when(
            col("trip_id").isNull(),
            "MISSING_TRIP_ID"
        ),

        when(
            col("pickup_datetime").isNull()
            | (col("pickup_datetime") < start_date)
            | (col("pickup_datetime") >= end_date),
            "INVALID_PICKUP_DATE"
        ),

        when(
            col("dropoff_datetime").isNull()
            | col("pickup_datetime").isNull()
            | (
                col("dropoff_datetime")
                <= col("pickup_datetime")
            ),
            "INVALID_DURATION"
        ),

        when(
            col("trip_distance_km").isNull()
            | isnan(col("trip_distance_km"))
            | (col("trip_distance_km") <= 0)
            | (col("trip_distance_km") == float("inf")),
            "INVALID_DISTANCE"
        ),

        when(
            col("fare_amount").isNull()
            | isnan(col("fare_amount"))
            | (col("fare_amount") < 0)
            | (col("fare_amount") == float("inf")),
            "INVALID_FARE"
        ),

        when(
            col("passenger_count").isNull()
            | (col("passenger_count") <= 0),
            "INVALID_PASSENGER_COUNT"
        ),

        when(
            invalid_coordinates,
            "INVALID_COORDINATES"
        )
    )
)


# ==========================================
# 8. Classify trips
# ==========================================

validated_df = validated_df.withColumn(
    "validation_status",
    when(
        col("error_reason") == "",
        "VALID"
    ).otherwise("INVALID")
)

valid_trips = validated_df.filter(
    col("validation_status") == "VALID"
)

invalid_trips = validated_df.filter(
    col("validation_status") == "INVALID"
)


# ==========================================
# 9. Feature engineering
# ==========================================

features_df = valid_trips.withColumn(
    "trip_duration_minutes",
    (
        col("dropoff_datetime").cast("double")
        - col("pickup_datetime").cast("double")
    ) / 60.0
)

features_df = features_df.withColumn(
    "average_speed_kmh",
    spark_round(
        col("trip_distance_km")
        / (col("trip_duration_minutes") / 60.0),
        2
    )
)

features_df = features_df.withColumn(
    "fare_per_km",
    spark_round(
        col("fare_amount")
        / col("trip_distance_km"),
        2
    )
)


# ==========================================
# 10. Extract temporal features
# ==========================================

features_df = features_df.withColumn(
    "pickup_local_datetime",
    from_utc_timestamp(
        col("pickup_datetime"),
        "America/New_York"
    )
)

features_df = (
    features_df

    .withColumn(
        "pickup_hour",
        hour(col("pickup_local_datetime"))
    )

    .withColumn(
        "pickup_day",
        date_format(
            col("pickup_local_datetime"),
            "EEEE"
        )
    )

    .withColumn(
        "pickup_date",
        to_date(col("pickup_local_datetime"))
    )

    .withColumn(
        "trip_duration_minutes",
        spark_round(
            col("trip_duration_minutes"),
            2
        )
    )
)


# ==========================================
# 11. Create geographical geometries
# ==========================================

geo_df = (
    features_df

    .withColumn(
        "pickup_geometry",
        expr("""
            ST_SetSRID(
                ST_Point(
                    pickup_longitude,
                    pickup_latitude
                ),
                4326
            )
        """)
    )

    .withColumn(
        "dropoff_geometry",
        expr("""
            ST_SetSRID(
                ST_Point(
                    dropoff_longitude,
                    dropoff_latitude
                ),
                4326
            )
        """)
    )
)


# ==========================================
# 12. Calculate geographical distance
# ==========================================

geo_df = geo_df.withColumn(
    "straight_line_distance_km",
    spark_round(
        expr("""
            ST_DistanceSphere(
                pickup_geometry,
                dropoff_geometry
            )
        """) / 1000.0,
        2
    )
)


# ==========================================
# 13. Convert geometries to WKT
# ==========================================

geo_df = (
    geo_df

    .withColumn(
        "pickup_wkt",
        expr("ST_AsText(pickup_geometry)")
    )

    .withColumn(
        "dropoff_wkt",
        expr("ST_AsText(dropoff_geometry)")
    )

    .withColumn(
        "same_zone",
        col("pickup_zone_id") == col("dropoff_zone_id")
    )
)


# ==========================================
# 14. Prepare clean messages
# ==========================================

clean_payload = valid_trips.drop("raw_message")

clean_messages = clean_payload.select(
    lit(CLEAN_TOPIC).alias("topic"),

    col("trip_id").cast("string").alias("key"),

    to_json(
        struct(*clean_payload.columns),
        {"ignoreNullFields": "false"}
    ).alias("value")
)


# ==========================================
# 15. Prepare invalid messages
# ==========================================

error_messages = invalid_trips.select(
    lit(ERROR_TOPIC).alias("topic"),

    coalesce(
        col("trip_id"),
        concat_ws(
            "-",
            lit("error"),
            col("partition").cast("string"),
            col("offset").cast("string")
        )
    ).alias("key"),

    to_json(
        struct(*invalid_trips.columns),
        {"ignoreNullFields": "false"}
    ).alias("value")
)


# ==========================================
# 16. Prepare processed messages
# ==========================================

processed_payload = geo_df.drop(
    "pickup_geometry",
    "dropoff_geometry",
    "raw_message",
    "pickup_local_datetime"
)

processed_messages = processed_payload.select(
    lit(PROCESSED_TOPIC).alias("topic"),

    col("trip_id").cast("string").alias("key"),

    to_json(
        struct(*processed_payload.columns),
        {"ignoreNullFields": "false"}
    ).alias("value")
)


# ==========================================
# 17. Combine all output streams
# ==========================================

output_df = (
    clean_messages
    .unionByName(error_messages)
    .unionByName(processed_messages)
)


# ==========================================
# 18. Publish results to Kafka
# ==========================================

query = (
    output_df.writeStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_SERVER)
    .option("checkpointLocation", CHECKPOINT)
    .outputMode("append")
    .trigger(processingTime="5 seconds")
    .start()
)


# ==========================================
# 19. Display pipeline status
# ==========================================

print("\n======================================")
print(" NYC TAXI STREAMING PIPELINE STARTED")
print("======================================")

print(f"\nInput topic: {RAW_TOPIC}")

print("\nOutput topics:")
print(f"  - {CLEAN_TOPIC}")
print(f"  - {PROCESSED_TOPIC}")
print(f"  - {ERROR_TOPIC}")

print(f"\nCheckpoint: {CHECKPOINT}")
print("\nWaiting for incoming taxi trips...\n")


# ==========================================
# 20. Keep the pipeline running
# ==========================================

try:
    while query.isActive:

        query.awaitTermination(10)

        progress = query.lastProgress

        if progress:
            print(
                f"Batch: {progress['batchId']} | "
                f"Input rows: {progress['numInputRows']} | "
                f"Duration: "
                f"{progress['durationMs'].get('triggerExecution', 0)} ms",
                flush=True
            )

except KeyboardInterrupt:
    print("\nStreaming pipeline stopped.")

finally:
    query.stop()
    spark.stop()