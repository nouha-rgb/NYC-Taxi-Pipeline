from sedona.spark import SedonaContext
from pyspark.sql.functions import (
    col, from_json, when, lit,
    concat_ws, isnan
)
from pyspark.sql.types import (
    StructType, StructField, StringType,
    IntegerType, DoubleType, TimestampType
)

# 1. Initialize Spark and Sedona
config = (
    SedonaContext.builder()
    .appName("NYC Taxi - Data Validation")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "3")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark = SedonaContext.create(config)
spark.sparkContext.setLogLevel("ERROR")

# 2. Define JSON schema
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

# 3. Read Kafka streaming data
kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "taxi-trips-raw-2025")
    .option("startingOffsets", "earliest")
    .load()
)

# 4. Parse JSON and preserve original message
parsed_df = kafka_df.select(
    from_json(
        col("value").cast("string"), schema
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

# 5. Define valid date range in UTC
# January 2025 in New York local time
start_date = lit("2025-01-01 05:00:00").cast("timestamp")
end_date = lit("2025-02-01 05:00:00").cast("timestamp")

# 6. Define geographical validation
invalid_coordinates = (
    col("pickup_longitude").isNull()
    | col("pickup_latitude").isNull()
    | col("dropoff_longitude").isNull()
    | col("dropoff_latitude").isNull()
    | ~col("pickup_longitude").between(-180, 180)
    | ~col("dropoff_longitude").between(-180, 180)
    | ~col("pickup_latitude").between(-90, 90)
    | ~col("dropoff_latitude").between(-90, 90)
)

# 7. Apply validation rules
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

# 8. Classify trips
validated_df = validated_df.withColumn(
    "validation_status",
    when(
        col("error_reason") == "",
        "VALID"
    ).otherwise("INVALID")
)

# 9. Display validation results
query = (
    validated_df.select(
        "trip_id",
        "pickup_datetime",
        "trip_distance_km",
        "fare_amount",
        "validation_status",
        "error_reason"
    )
    .writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", "false")
    .option("numRows", 50)
    .start()
)

print("\n===== DATA VALIDATION STARTED =====")

query.awaitTermination()