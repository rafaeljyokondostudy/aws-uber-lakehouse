from pyspark.sql import SparkSession

CATALOG = "uber_catalog"
DATABASE = "uber_database"
TABLE = "iceberg_smoke_test"

TABLE_IDENTIFIER = f"{CATALOG}.{DATABASE}.{TABLE}"


def create_spark_session():

    spark = (
        SparkSession.builder.appName("UberLakehouse-Iceberg-SmokeTest")
        # Iceberg Spark extensions
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        # Configure Glue Catalog
        .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(
            f"spark.sql.catalog.{CATALOG}.catalog-impl",
            "org.apache.iceberg.aws.glue.GlueCatalog",
        )
        .config(
            f"spark.sql.catalog.{CATALOG}.warehouse",
            "s3://uber-lakehouse-processed/warehouse/",
        )
        .config(
            f"spark.sql.catalog.{CATALOG}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO"
        )
        .getOrCreate()
    )

    return spark


def main():

    spark = create_spark_session()

    print("=" * 60)
    print("UBER LAKEHOUSE - ICEBERG SMOKE TEST")
    print("=" * 60)

    print(f"Spark Version: {spark.version}")

    # 1. Create database if it doesn't exist
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {CATALOG}.{DATABASE}")

    # 2. Remove the previous test table, if any
    # This makes the test repeatable.
    spark.sql(f"DROP TABLE IF EXISTS {TABLE_IDENTIFIER}")

    # 3. Create Iceberg table
    spark.sql(f"""
        CREATE TABLE {TABLE_IDENTIFIER} (
            ride_id BIGINT,
            passenger_count INT,
            fare DOUBLE
        )
        USING iceberg
        TBLPROPERTIES (
            'format-version' = '2'
        )
    """)

    print("\nIceberg table created successfully!")

    # 4. Insert initial records
    spark.sql(f"""
        INSERT INTO {TABLE_IDENTIFIER}
        VALUES
            (1, 1, 15.50),
            (2, 2, 22.00),
            (3, 1, 10.50)
    """)

    print("\nInitial records:")
    spark.table(TABLE_IDENTIFIER).show()

    # 5. Create source data for MERGE INTO
    updates = [(1, 1, 18.75), (4, 3, 30.00)]  # Update existing ride  # Insert new ride

    columns = ["ride_id", "passenger_count", "fare"]

    updates_df = spark.createDataFrame(updates, columns)

    updates_df.createOrReplaceTempView("updates")

    # 6. Execute MERGE INTO
    spark.sql(f"""
        MERGE INTO {TABLE_IDENTIFIER} AS target
        USING updates AS source
        ON target.ride_id = source.ride_id

        WHEN MATCHED THEN
            UPDATE SET
                target.passenger_count = source.passenger_count,
                target.fare = source.fare

        WHEN NOT MATCHED THEN
            INSERT (
                ride_id,
                passenger_count,
                fare
            )
            VALUES (
                source.ride_id,
                source.passenger_count,
                source.fare
            )
    """)

    print("\nRecords after MERGE INTO:")
    result = spark.table(TABLE_IDENTIFIER)
    result.orderBy("ride_id").show()

    # 7. Validate results
    total_records = result.count()

    updated_ride = result.filter("ride_id = 1").first()

    inserted_ride = result.filter("ride_id = 4").first()

    assert total_records == 4
    assert updated_ride["fare"] == 18.75
    assert inserted_ride is not None

    print("\nAll validations passed!")

    print(f"Total records: {total_records}")
    print(f"Updated ride fare: {updated_ride['fare']}")
    print(f"Inserted ride ID: {inserted_ride['ride_id']}")

    # 8. Inspect Iceberg history
    print("\nIceberg snapshots:")
    spark.sql(f"SELECT * FROM {CATALOG}.{DATABASE}.{TABLE}.snapshots").show(
        truncate=False
    )

    spark.stop()


if __name__ == "__main__":
    main()
