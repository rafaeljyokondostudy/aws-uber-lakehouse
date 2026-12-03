from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

DATABASE = "uber_database"
CATALOG = "uber_catalog"

SILVER_TABLE = f"{CATALOG}.{DATABASE}.silver_uber_rides"
DRIVER_DIMENSION = f"{CATALOG}.{DATABASE}.gold_dim_driver"


def create_spark_session():

    return (
        SparkSession.builder.appName("UberLakehouseGoldDriverDimension")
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


def create_driver_dimension(spark):

    print("Reading Silver table...")

    silver = spark.table(SILVER_TABLE)

    drivers = (
        silver.select("driver_number")
        .distinct()
        .filter(F.col("driver_number").isNotNull())
    )

    # Generate deterministic surrogate keys.
    key_window = Window.orderBy("driver_number")

    driver_dimension = drivers.withColumn(
        "driver_key", F.row_number().over(key_window)
    ).select("driver_key", "driver_number")

    # Validate dimension.
    total_drivers = driver_dimension.count()

    distinct_drivers = driver_dimension.select("driver_number").distinct().count()

    distinct_keys = driver_dimension.select("driver_key").distinct().count()

    print("\n===== DRIVER DIMENSION VALIDATION =====")

    print(f"Total drivers: {total_drivers}")
    print(f"Distinct drivers: {distinct_drivers}")
    print(f"Distinct keys: {distinct_keys}")

    if total_drivers != distinct_drivers:
        raise ValueError("Duplicate drivers detected!")

    if total_drivers != distinct_keys:
        raise ValueError("Duplicate surrogate keys detected!")

    # Write Iceberg table.
    print("\nWriting driver dimension...")

    (driver_dimension.writeTo(DRIVER_DIMENSION).using("iceberg").createOrReplace())

    print("\n===== DRIVER DIMENSION CREATED =====")

    driver_dimension.orderBy("driver_key").show(20, False)

    print(f"Table: {DRIVER_DIMENSION}")

    print("Driver dimension completed successfully.")


def main():

    spark = create_spark_session()

    try:
        create_driver_dimension(spark)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
