from pyspark.sql import SparkSession
from pyspark.sql.functions import col, row_number
from pyspark.sql.window import Window

# ============================================================
# SPARK SESSION
# ============================================================

spark = (
    SparkSession.builder.appName("Gold Route Dimension")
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
GOLD_TABLE = "uber_catalog.uber_database.gold_dim_route"


# ============================================================
# READ SILVER
# ============================================================

print("Reading Silver table...")

silver_df = spark.table(SILVER_TABLE)


# ============================================================
# EXTRACT DISTINCT ROUTES
# ============================================================

route_df = (
    silver_df.select(col("route_taken").alias("route_name"))
    .filter(col("route_name").isNotNull())
    .distinct()
)


# ============================================================
# GENERATE SURROGATE KEYS
# ============================================================

window_spec = Window.orderBy("route_name")

route_dim = route_df.withColumn("route_key", row_number().over(window_spec)).select(
    col("route_key").cast("int"), col("route_name")
)


# ============================================================
# VALIDATION
# ============================================================

total_routes = route_dim.count()

distinct_routes = route_dim.select("route_name").distinct().count()

distinct_keys = route_dim.select("route_key").distinct().count()

null_routes = route_dim.filter(col("route_name").isNull()).count()

print("\n===== ROUTE DIMENSION VALIDATION =====")

print(f"Total routes: {total_routes}")
print(f"Distinct routes: {distinct_routes}")
print(f"Distinct keys: {distinct_keys}")
print(f"Null routes: {null_routes}")

if not (total_routes == distinct_routes == distinct_keys) or null_routes > 0:
    raise ValueError("Route dimension validation failed!")


# ============================================================
# WRITE GOLD TABLE
# ============================================================

print("\nWriting route dimension...")

(route_dim.writeTo(GOLD_TABLE).using("iceberg").createOrReplace())


# ============================================================
# DISPLAY RESULTS
# ============================================================

print("\n===== ROUTE DIMENSION CREATED =====")

spark.table(GOLD_TABLE).orderBy("route_key").show(100, truncate=False)

print(f"Table: {GOLD_TABLE}")

print("\nRoute dimension completed successfully!")

spark.stop()
