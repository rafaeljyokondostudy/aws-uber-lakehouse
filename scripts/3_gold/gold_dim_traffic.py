from pyspark.sql import SparkSession
from pyspark.sql.functions import col, row_number
from pyspark.sql.window import Window

# ============================================================
# SPARK SESSION
# ============================================================

spark = (
    SparkSession.builder.appName("Gold Traffic Dimension")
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
GOLD_TABLE = "uber_catalog.uber_database.gold_dim_traffic"


# ============================================================
# READ SILVER
# ============================================================

print("Reading Silver table...")

silver_df = spark.table(SILVER_TABLE)


# ============================================================
# EXTRACT DISTINCT TRAFFIC CONDITIONS
# ============================================================

traffic_df = (
    silver_df.select(col("traffic_conditions").alias("traffic_condition"))
    .filter(col("traffic_condition").isNotNull())
    .distinct()
)


# ============================================================
# GENERATE SURROGATE KEYS
# ============================================================

window_spec = Window.orderBy("traffic_condition")

traffic_dim = traffic_df.withColumn(
    "traffic_key", row_number().over(window_spec)
).select(col("traffic_key").cast("int"), col("traffic_condition"))


# ============================================================
# VALIDATION
# ============================================================

total_traffic = traffic_dim.count()

distinct_traffic = traffic_dim.select("traffic_condition").distinct().count()

distinct_keys = traffic_dim.select("traffic_key").distinct().count()

null_traffic = traffic_dim.filter(col("traffic_condition").isNull()).count()

print("\n===== TRAFFIC DIMENSION VALIDATION =====")

print(f"Total traffic conditions: {total_traffic}")
print(f"Distinct traffic conditions: {distinct_traffic}")
print(f"Distinct keys: {distinct_keys}")
print(f"Null traffic conditions: {null_traffic}")

if not (total_traffic == distinct_traffic == distinct_keys) or null_traffic > 0:
    raise ValueError("Traffic dimension validation failed!")


# ============================================================
# WRITE GOLD TABLE
# ============================================================

print("\nWriting traffic dimension...")

(traffic_dim.writeTo(GOLD_TABLE).using("iceberg").createOrReplace())


# ============================================================
# DISPLAY RESULTS
# ============================================================

print("\n===== TRAFFIC DIMENSION CREATED =====")

spark.table(GOLD_TABLE).orderBy("traffic_key").show(100, truncate=False)

print(f"Table: {GOLD_TABLE}")

print("\nTraffic dimension completed successfully!")

spark.stop()
