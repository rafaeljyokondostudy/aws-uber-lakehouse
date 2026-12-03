from pyspark.sql import SparkSession
from pyspark.sql.functions import col, row_number
from pyspark.sql.window import Window

# ============================================================
# SPARK SESSION
# ============================================================

spark = (
    SparkSession.builder.appName("Gold Location Dimension")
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

GOLD_TABLE = "uber_catalog.uber_database.gold_dim_location"


# ============================================================
# READ SILVER
# ============================================================

print("Reading Silver table...")

silver_df = spark.table(SILVER_TABLE)


# ============================================================
# EXTRACT DISTINCT LOCATIONS
# ============================================================

start_locations = silver_df.select(col("start_point").alias("location_name"))

end_locations = silver_df.select(col("end_point").alias("location_name"))

locations_df = (
    start_locations.unionByName(end_locations)
    .filter(col("location_name").isNotNull())
    .distinct()
)


# ============================================================
# GENERATE SURROGATE KEYS
# ============================================================

window_spec = Window.orderBy("location_name")

location_dim = locations_df.withColumn(
    "location_key", row_number().over(window_spec)
).select(col("location_key").cast("int"), col("location_name"))


# ============================================================
# VALIDATION
# ============================================================

total_locations = location_dim.count()

distinct_locations = location_dim.select("location_name").distinct().count()

distinct_keys = location_dim.select("location_key").distinct().count()

null_locations = location_dim.filter(col("location_name").isNull()).count()

print("\n===== LOCATION DIMENSION VALIDATION =====")

print(f"Total locations: {total_locations}")
print(f"Distinct locations: {distinct_locations}")
print(f"Distinct keys: {distinct_keys}")
print(f"Null locations: {null_locations}")

if not (total_locations == distinct_locations == distinct_keys) or null_locations > 0:
    raise ValueError("Location dimension validation failed!")


# ============================================================
# WRITE GOLD TABLE
# ============================================================

print("\nWriting location dimension...")

(location_dim.writeTo(GOLD_TABLE).using("iceberg").createOrReplace())


# ============================================================
# DISPLAY RESULTS
# ============================================================

print("\n===== LOCATION DIMENSION CREATED =====")

spark.table(GOLD_TABLE).orderBy("location_key").show(100, truncate=False)

print(f"Table: {GOLD_TABLE}")

print("\nLocation dimension completed successfully!")

spark.stop()
