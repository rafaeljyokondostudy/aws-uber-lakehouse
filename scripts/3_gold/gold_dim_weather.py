from pyspark.sql import SparkSession
from pyspark.sql.functions import col, row_number
from pyspark.sql.window import Window

# ============================================================
# SPARK SESSION
# ============================================================

spark = (
    SparkSession.builder.appName("Gold Weather Dimension")
    .config(
        "spark.sql.extensions",
        "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    )
    .config("spark.sql.catalog.uber_catalog", "org.apache.iceberg.spark.SparkCatalog")
    .config(
        "spark.sql.catalog.uber_catalog.catalog-impl",
        "org.apache.iceberg.aws.glue.GlueCatalog",
    )
    .config(
        "spark.sql.catalog.uber_catalog.warehouse",
        "s3://uber-lakehouse-processed/warehouse/",
    )
    .config(
        "spark.sql.catalog.uber_catalog.io-impl", "org.apache.iceberg.aws.s3.S3FileIO"
    )
    .getOrCreate()
)


# ============================================================
# CONFIGURATION
# ============================================================

SILVER_TABLE = "uber_catalog.uber_database.silver_uber_rides"
GOLD_TABLE = "uber_catalog.uber_database.gold_dim_weather"


# ============================================================
# READ SILVER
# ============================================================

print("Reading Silver table...")

silver_df = spark.table(SILVER_TABLE)


# ============================================================
# EXTRACT DISTINCT WEATHER CONDITIONS
# ============================================================

weather_df = (
    silver_df.select(col("weather_conditions").alias("weather_condition"))
    .filter(col("weather_condition").isNotNull())
    .distinct()
)


# ============================================================
# GENERATE SURROGATE KEYS
# ============================================================

window_spec = Window.orderBy("weather_condition")

weather_dim = weather_df.withColumn(
    "weather_key", row_number().over(window_spec)
).select(col("weather_key").cast("int"), col("weather_condition"))


# ============================================================
# VALIDATION
# ============================================================

total_weather = weather_dim.count()

distinct_weather = weather_dim.select("weather_condition").distinct().count()

distinct_keys = weather_dim.select("weather_key").distinct().count()

null_weather = weather_dim.filter(col("weather_condition").isNull()).count()

print("\n===== WEATHER DIMENSION VALIDATION =====")

print(f"Total weather conditions: {total_weather}")
print(f"Distinct weather conditions: {distinct_weather}")
print(f"Distinct keys: {distinct_keys}")
print(f"Null weather conditions: {null_weather}")

if not (total_weather == distinct_weather == distinct_keys) or null_weather > 0:
    raise ValueError("Weather dimension validation failed!")


# ============================================================
# WRITE GOLD TABLE
# ============================================================

print("\nWriting weather dimension...")

(weather_dim.writeTo(GOLD_TABLE).using("iceberg").createOrReplace())


# ============================================================
# DISPLAY RESULTS
# ============================================================

print("\n===== WEATHER DIMENSION CREATED =====")

spark.table(GOLD_TABLE).orderBy("weather_key").show(100, truncate=False)

print(f"Table: {GOLD_TABLE}")

print("\nWeather dimension completed successfully!")

spark.stop()
