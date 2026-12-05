from pyspark.sql import SparkSession
from pyspark.sql.functions import col, countDistinct

# ============================================================
# SPARK SESSION
# ============================================================

spark = (
    SparkSession.builder.appName("Gold Uber Rides Fact")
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

DATABASE = "uber_catalog.uber_database"

SILVER_TABLE = f"{DATABASE}.silver_uber_rides"

DATE_TABLE = f"{DATABASE}.gold_dim_date"
DRIVER_TABLE = f"{DATABASE}.gold_dim_driver"
LOCATION_TABLE = f"{DATABASE}.gold_dim_location"
WEATHER_TABLE = f"{DATABASE}.gold_dim_weather"
TRAFFIC_TABLE = f"{DATABASE}.gold_dim_traffic"
PAYMENT_TABLE = f"{DATABASE}.gold_dim_payment"
ROUTE_TABLE = f"{DATABASE}.gold_dim_route"

FACT_TABLE = f"{DATABASE}.gold_fact_uber_rides"


# ============================================================
# READ TABLES
# ============================================================

print("Reading Silver table and Gold dimensions...")

silver = spark.table(SILVER_TABLE).alias("s")

date_dim = spark.table(DATE_TABLE).alias("d")
driver_dim = spark.table(DRIVER_TABLE).alias("dr")
location_dim = spark.table(LOCATION_TABLE).alias("l")
weather_dim = spark.table(WEATHER_TABLE).alias("w")
traffic_dim = spark.table(TRAFFIC_TABLE).alias("t")
payment_dim = spark.table(PAYMENT_TABLE).alias("p")
route_dim = spark.table(ROUTE_TABLE).alias("r")


# ============================================================
# JOIN DIMENSIONS
# ============================================================

print("\nJoining Silver with Gold dimensions...")

start_location_dim = spark.table(LOCATION_TABLE).alias("sl")
end_location_dim = spark.table(LOCATION_TABLE).alias("el")

fact_df = (
    silver.join(date_dim, col("s.date") == col("d.full_date"), "left")
    .join(driver_dim, col("s.driver_number") == col("dr.driver_number"), "left")
    .join(start_location_dim, col("s.start_point") == col("sl.location_name"), "left")
    .join(end_location_dim, col("s.end_point") == col("el.location_name"), "left")
    .join(
        weather_dim, col("s.weather_conditions") == col("w.weather_condition"), "left"
    )
    .join(
        traffic_dim, col("s.traffic_conditions") == col("t.traffic_condition"), "left"
    )
    .join(payment_dim, col("s.payment_method") == col("p.payment_method"), "left")
    .join(route_dim, col("s.route_taken") == col("r.route_name"), "left")
    .select(
        # Record identifier
        col("s.record_hash"),
        # Foreign keys
        col("d.date_key"),
        col("dr.driver_key"),
        col("sl.location_key").alias("start_location_key"),
        col("el.location_key").alias("end_location_key"),
        col("w.weather_key"),
        col("t.traffic_key"),
        col("p.payment_key"),
        col("r.route_key"),
        # Measures
        col("s.distance_travelled").cast("double"),
        col("s.speed").cast("double"),
        col("s.duration").cast("int"),
        col("s.fare_amount").cast("double"),
        col("s.driver_rating").cast("double"),
        col("s.passenger_count").cast("int"),
        # Data lineage
        col("s._source_file"),
        col("s._batch_id"),
        col("s._ingestion_timestamp"),
    )
)

# ============================================================
# VALIDATION
# ============================================================

print("\n===== FACT TABLE VALIDATION =====")

fact_df.cache()

silver_count = silver.count()
fact_count = fact_df.count()

distinct_hashes = fact_df.select("record_hash").distinct().count()

null_hashes = fact_df.filter(col("record_hash").isNull()).count()

print(f"Silver records: {silver_count}")
print(f"Fact records: {fact_count}")
print(f"Distinct record hashes: {distinct_hashes}")
print(f"Null record hashes: {null_hashes}")


# ============================================================
# FOREIGN KEY VALIDATION
# ============================================================

foreign_keys = [
    "date_key",
    "driver_key",
    "start_location_key",
    "end_location_key",
    "weather_key",
    "traffic_key",
    "payment_key",
    "route_key",
]

print("\n===== FOREIGN KEY VALIDATION =====")

fk_validation_failed = False

for fk in foreign_keys:

    null_count = fact_df.filter(col(fk).isNull()).count()

    print(f"{fk}: {null_count} null values")

    if null_count > 0:
        fk_validation_failed = True


# ============================================================
# FINAL VALIDATION
# ============================================================

if silver_count != fact_count:
    raise ValueError("Fact record count does not match Silver!")

if fact_count != distinct_hashes:
    raise ValueError("Duplicate record hashes found!")

if null_hashes > 0:
    raise ValueError("Null record hashes found!")

if fk_validation_failed:
    raise ValueError("Foreign key validation failed!")

print("\nAll fact table validations passed!")


# ============================================================
# WRITE GOLD FACT TABLE
# ============================================================

print("\nWriting fact table...")

(fact_df.writeTo(FACT_TABLE).using("iceberg").createOrReplace())

print(f"\nTable: {FACT_TABLE}")

print("\n===== FACT TABLE CREATED =====")

spark.table(FACT_TABLE).show(10, truncate=False)

print("\nFact table completed successfully!")

fact_df.unpersist()
spark.stop()
