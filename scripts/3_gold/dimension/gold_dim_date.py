from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# ============================================================
# CONFIGURATION
# ============================================================

DATABASE = "uber_database"
CATALOG = "uber_catalog"

SILVER_TABLE = f"{CATALOG}.{DATABASE}.silver_uber_rides"

DATE_DIMENSION = f"{CATALOG}.{DATABASE}.gold_dim_date"


# ============================================================
# SPARK SESSION
# ============================================================


def create_spark_session():

    return (
        SparkSession.builder.appName("UberLakehouseGoldDateDimension")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(
            "spark.sql.catalog.uber_catalog", "org.apache.iceberg.spark.SparkCatalog"
        )
        .config(
            "spark.sql.catalog.uber_catalog.catalog-impl",
            "org.apache.iceberg.aws.glue.GlueCatalog",
        )
        .config(
            "spark.sql.catalog.uber_catalog.warehouse",
            "s3://uber-lakehouse-processed/warehouse/",
        )
        .config(
            "spark.sql.catalog.uber_catalog.io-impl",
            "org.apache.iceberg.aws.s3.S3FileIO",
        )
        .getOrCreate()
    )


# ============================================================
# DATE DIMENSION
# ============================================================


def create_date_dimension(spark):

    print("Reading Silver table...")

    silver = spark.table(SILVER_TABLE)

    # --------------------------------------------------------
    # Extract unique dates
    # --------------------------------------------------------

    dates = silver.select("date").distinct().filter(F.col("date").isNotNull())

    # --------------------------------------------------------
    # Generate date dimension attributes
    # --------------------------------------------------------

    date_dimension = (
        dates.withColumnRenamed("date", "full_date")
        .withColumn(
            "date_key", F.date_format(F.col("full_date"), "yyyyMMdd").cast("int")
        )
        .withColumn("day", F.dayofmonth("full_date"))
        .withColumn("month", F.month("full_date"))
        .withColumn("month_name", F.date_format("full_date", "MMMM"))
        .withColumn("quarter", F.quarter("full_date"))
        .withColumn("year", F.year("full_date"))
        .withColumn("day_of_week", F.date_format("full_date", "EEEE"))
        .withColumn("day_of_week_number", F.dayofweek("full_date"))
        .withColumn("week_of_year", F.weekofyear("full_date"))
        .withColumn("is_weekend", F.dayofweek("full_date").isin(1, 7))
    )

    # --------------------------------------------------------
    # Arrange columns
    # --------------------------------------------------------

    date_dimension = date_dimension.select(
        "date_key",
        "full_date",
        "day",
        "month",
        "month_name",
        "quarter",
        "year",
        "day_of_week",
        "day_of_week_number",
        "week_of_year",
        "is_weekend",
    )

    # --------------------------------------------------------
    # Validate dimension
    # --------------------------------------------------------

    total_dates = date_dimension.count()

    distinct_keys = date_dimension.select("date_key").distinct().count()

    print("\n===== DATE DIMENSION VALIDATION =====")

    print(f"Total dates: {total_dates}")
    print(f"Distinct date keys: {distinct_keys}")

    if total_dates != distinct_keys:
        raise ValueError("Duplicate date keys detected!")

    # --------------------------------------------------------
    # Write Iceberg table
    # --------------------------------------------------------

    print("\nWriting date dimension...")

    (date_dimension.writeTo(DATE_DIMENSION).using("iceberg").createOrReplace())

    print("\n===== DATE DIMENSION CREATED =====")

    date_dimension.orderBy("full_date").show(20, False)

    print(f"Table: {DATE_DIMENSION}")

    print("Date dimension completed successfully.")


# ============================================================
# MAIN
# ============================================================


def main():

    spark = create_spark_session()

    try:
        create_date_dimension(spark)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
