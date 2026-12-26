from sedona.spark import SedonaContext

# 1. Initialize Spark and Sedona
config = (
    SedonaContext.builder()
    .appName("NYC Taxi - Kafka Streaming Test")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "3")
    .getOrCreate()
)

spark = SedonaContext.create(config)

spark.sparkContext.setLogLevel("ERROR")

# 2. Read streaming data from Kafka
kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "taxi-trips-raw-2025")
    .option("startingOffsets", "earliest")
    .load()
)

# 3. Convert binary messages into strings
messages = kafka_df.selectExpr(
    "CAST(key AS STRING) AS trip_id",
    "CAST(value AS STRING) AS message",
    "partition",
    "offset"
)

# 4. Display incoming messages
query = (
    messages.writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", "false")
    .option("numRows", 50)
    .start()
)

print("\n===== SPARK KAFKA STREAMING STARTED =====")

# 5. Keep listening
query.awaitTermination()