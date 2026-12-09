from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Initialize SparkSession
spark = (
    SparkSession.builder.appName("DriverPerformanceAnalytics")
    # Register AWS Glue as an Iceberg catalog
    .config("spark.sql.catalog.AWSDataCatalog", "org.apache.iceberg.spark.SparkCatalog")
    .config(
        "spark.sql.catalog.AWSDataCatalog.catalog-impl",
        "org.apache.iceberg.aws.glue.GlueCatalog",
    )
    .config(
        "spark.sql.catalog.AWSDataCatalog.io-impl", "org.apache.iceberg.aws.s3.S3FileIO"
    )
    .config(
        "spark.sql.catalog.AWSDataCatalog.warehouse",
        "s3://uber-lakehouse-processed/warehouse/",
    )
    .getOrCreate()
)

# Read Gold tables
fact_df = spark.table("AWSDataCatalog.uber_database.gold_fact_uber_rides")
driver_df = spark.table("AWSDataCatalog.uber_database.gold_dim_driver")

print("Fact records:", fact_df.count())
print("Driver records:", driver_df.count())

# Aggregate fact table first
driver_metrics_df = fact_df.groupBy("driver_key").agg(
    F.count("*").alias("total_rides"),
    F.sum("fare_amount").alias("total_revenue"),
    F.avg("fare_amount").alias("average_fare"),
    F.sum("distance_travelled").alias("total_distance_km"),
    F.avg("distance_travelled").alias("average_distance_km"),
    F.avg("speed").alias("average_speed_kmh"),
    F.avg("duration").alias("average_duration_seconds"),
    F.avg("driver_rating").alias("average_rating"),
)


# Join aggregated metrics with driver dimension
driver_performance_df = (
    driver_metrics_df.join(driver_df, on="driver_key", how="inner")
    .withColumn(
        "revenue_per_km",
        F.col("total_revenue")
        / F.when(F.col("total_distance_km") != 0, F.col("total_distance_km")),
    )
    .select(
        "driver_number",
        "total_rides",
        F.round("total_revenue", 2).alias("total_revenue"),
        F.round("average_fare", 2).alias("average_fare"),
        F.round("total_distance_km", 2).alias("total_distance_km"),
        F.round("average_distance_km", 2).alias("average_distance_km"),
        F.round("average_speed_kmh", 2).alias("average_speed_kmh"),
        F.round("average_duration_seconds", 2).alias("average_duration_seconds"),
        F.round("average_rating", 2).alias("average_rating"),
        F.round("revenue_per_km", 2).alias("revenue_per_km"),
    )
    .orderBy(F.col("total_revenue").desc())
)


# Display results
driver_performance_df.show(truncate=False)
