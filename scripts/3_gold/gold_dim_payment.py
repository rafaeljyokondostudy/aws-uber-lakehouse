from pyspark.sql import SparkSession
from pyspark.sql.functions import col, row_number
from pyspark.sql.window import Window

# ============================================================
# SPARK SESSION
# ============================================================

spark = (
    SparkSession.builder.appName("Gold Payment Dimension")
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
GOLD_TABLE = "uber_catalog.uber_database.gold_dim_payment"


# ============================================================
# READ SILVER
# ============================================================

print("Reading Silver table...")

silver_df = spark.table(SILVER_TABLE)


# ============================================================
# EXTRACT DISTINCT PAYMENT METHODS
# ============================================================

payment_df = (
    silver_df.select(col("payment_method").alias("payment_method"))
    .filter(col("payment_method").isNotNull())
    .distinct()
)


# ============================================================
# GENERATE SURROGATE KEYS
# ============================================================

window_spec = Window.orderBy("payment_method")

payment_dim = payment_df.withColumn(
    "payment_key", row_number().over(window_spec)
).select(col("payment_key").cast("int"), col("payment_method"))


# ============================================================
# VALIDATION
# ============================================================

total_payments = payment_dim.count()

distinct_payments = payment_dim.select("payment_method").distinct().count()

distinct_keys = payment_dim.select("payment_key").distinct().count()

null_payments = payment_dim.filter(col("payment_method").isNull()).count()

print("\n===== PAYMENT DIMENSION VALIDATION =====")

print(f"Total payment methods: {total_payments}")
print(f"Distinct payment methods: {distinct_payments}")
print(f"Distinct keys: {distinct_keys}")
print(f"Null payment methods: {null_payments}")

if not (total_payments == distinct_payments == distinct_keys) or null_payments > 0:
    raise ValueError("Payment dimension validation failed!")


# ============================================================
# WRITE GOLD TABLE
# ============================================================

print("\nWriting payment dimension...")

(payment_dim.writeTo(GOLD_TABLE).using("iceberg").createOrReplace())


# ============================================================
# DISPLAY RESULTS
# ============================================================

print("\n===== PAYMENT DIMENSION CREATED =====")

spark.table(GOLD_TABLE).orderBy("payment_key").show(100, truncate=False)

print(f"Table: {GOLD_TABLE}")

print("\nPayment dimension completed successfully!")

spark.stop()
