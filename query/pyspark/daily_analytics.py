from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Initialize SparkSession
spark = (
    SparkSession.builder.appName("DailyAnalytics")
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

date_df = spark.table("AWSDataCatalog.uber_database.gold_dim_date")


# Aggregate fact table by date_key
daily_metrics_df = fact_df.groupBy("date_key").agg(
    F.count("*").alias("total_rides"),
    F.sum("fare_amount").alias("total_revenue"),
    F.avg("fare_amount").alias("average_fare"),
    F.sum("distance_travelled").alias("total_distance_km"),
    F.avg("distance_travelled").alias("average_distance_km"),
    F.avg("speed").alias("average_speed_kmh"),
    F.avg("duration").alias("average_duration_seconds"),
    F.avg("driver_rating").alias("average_rating"),
)


# Join aggregated metrics with date dimension
daily_analytics_df = (
    daily_metrics_df.join(date_df, on="date_key", how="inner")
    .select(
        "full_date",
        "year",
        "month",
        "month_name",
        "total_rides",
        F.round("total_revenue", 2).alias("total_revenue"),
        F.round("average_fare", 2).alias("average_fare"),
        F.round("total_distance_km", 2).alias("total_distance_km"),
        F.round("average_distance_km", 2).alias("average_distance_km"),
        F.round("average_speed_kmh", 2).alias("average_speed_kmh"),
        F.round("average_duration_seconds", 2).alias("average_duration_seconds"),
        F.round("average_rating", 2).alias("average_rating"),
    )
    .orderBy("full_date")
)


# Display results
daily_analytics_df.show(truncate=False)


# Stop SparkSession
spark.stop()
