from sedona.spark import SedonaContext
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
    TimestampType
)

# 1. Initialize Spark and Sedona
config = (
    SedonaContext.builder()
    .appName("NYC Taxi - JSON Parsing")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "3")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark = SedonaContext.create(config)
spark.sparkContext.setLogLevel("ERROR")

# 2. Define the common JSON schema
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

# 3. Read Kafka messages
kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "taxi-trips-raw-2025")
    .option("startingOffsets", "earliest")
    .load()
)

# 4. Parse JSON messages
parsed_df = kafka_df.select(
    from_json(
        col("value").cast("string"),
        schema
    ).alias("data"),
    col("partition"),
    col("offset")
)

# 5. Extract individual columns
trips_df = parsed_df.select(
    "data.*",
    "partition",
    "offset"
)

# 6. Display the schema
print("\n===== TAXI DATA SCHEMA =====")
trips_df.printSchema()

# 7. Display selected columns
query = (
    trips_df.select(
        "trip_id",
        "pickup_datetime",
        "passenger_count",
        "trip_distance_km",
        "fare_amount"
    )
    .writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", "false")
    .option("numRows", 50)
    .start()
)

query.awaitTermination()