from sedona.spark import SedonaContext

# Initialize Spark
config = (
    SedonaContext.builder()
    .appName("NYC Taxi - Sedona Test")
    .master("local[2]")
    .config("spark.driver.memory", "2g")
    .getOrCreate()
)

# Initialize Sedona
sedona = SedonaContext.create(config)

sedona.sparkContext.setLogLevel("ERROR")

print("\n===== SPARK VERSION =====")
print(sedona.version)

# Test geographical functions
print("\n===== GEOSPATIAL TEST =====")

sedona.sql("""
    SELECT ST_AsText(
        ST_Point(-73.992455, 40.748476)
    ) AS pickup_geometry
""").show(truncate=False)

sedona.stop()

print("\n===== TEST COMPLETED =====")