from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, input_file_name, lit
from pyspark.sql.types import StructType, StructField, StringType

# ============================================================
# CONFIGURATION
# ============================================================

CATALOG = "uber_catalog"
DATABASE = "uber_database"
TABLE = "bronze_uber_rides"

TABLE_IDENTIFIER = f"{CATALOG}.{DATABASE}.{TABLE}"

SOURCE_FILES = [
    "s3://uber-lakehouse-raw/data/data-1.csv",
    "s3://uber-lakehouse-raw/data/data-2.csv",
    "s3://uber-lakehouse-raw/data/data-3.csv",
]

BATCH_ID = "initial-load-2026-12-01"


# ============================================================
# SOURCE SCHEMA
# ============================================================

SOURCE_SCHEMA = StructType(
    [
        StructField("Date", StringType(), True),
        StructField("driver_number", StringType(), True),
        StructField("start_point", StringType(), True),
        StructField("end_point", StringType(), True),
        StructField("distance_travelled", StringType(), True),
        StructField("speed", StringType(), True),
        StructField("start_time", StringType(), True),
        StructField("end_time", StringType(), True),
        StructField("driver_rating", StringType(), True),
        StructField("fare_amount", StringType(), True),
        StructField("weather_conditions", StringType(), True),
        StructField("traffic_conditions", StringType(), True),
        StructField("payment_method", StringType(), True),
        StructField("passenger_count", StringType(), True),
        StructField("duration", StringType(), True),
        StructField("route_taken", StringType(), True),
        StructField("_corrupt_record", StringType(), True),
    ]
)


# ============================================================
# SPARK SESSION
# ============================================================


def create_spark_session():

    return (
        SparkSession.builder.appName("UberLakehouse-Bronze-Ingestion")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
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


# ============================================================
# READ SOURCE FILES
# ============================================================


def read_source_files(spark):

    print("\nReading source CSV files...")

    df = (
        spark.read.format("csv")
        .schema(SOURCE_SCHEMA)
        .option("header", "true")
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .option("encoding", "UTF-8")
        .load(SOURCE_FILES)
    )

    return df


# ============================================================
# ADD INGESTION METADATA
# ============================================================


def add_metadata(df):

    return (
        df.withColumn("_source_file", input_file_name())
        .withColumn("_ingestion_timestamp", current_timestamp())
        .withColumn("_batch_id", lit(BATCH_ID))
    )


# ============================================================
# WRITE BRONZE TABLE
# ============================================================


def write_bronze_table(df, spark):

    print("\nChecking whether Bronze table already exists...")

    if spark.catalog.tableExists(TABLE_IDENTIFIER):
        raise RuntimeError(
            f"Table {TABLE_IDENTIFIER} already exists. "
            "Aborting to prevent accidental duplicate ingestion."
        )

    print("\nCreating Bronze Iceberg table...")

    (
        df.writeTo(TABLE_IDENTIFIER)
        .using("iceberg")
        .tableProperty("format-version", "2")
        .create()
    )

    print("\nBronze table created successfully!")


# ============================================================
# VALIDATION
# ============================================================


def validate_bronze_table(spark):

    print("\nValidating Bronze table...")

    bronze_df = spark.table(TABLE_IDENTIFIER)

    print("\nBronze schema:")
    bronze_df.printSchema()

    print("\nSample records:")
    bronze_df.show(10, truncate=False)

    print("\nTotal records:")
    print(bronze_df.count())

    print("\nRecords by source file:")

    (bronze_df.groupBy("_source_file").count().show(truncate=False))

    malformed_count = bronze_df.filter("_corrupt_record IS NOT NULL").count()

    print(f"Malformed CSV records: {malformed_count}")


# ============================================================
# MAIN
# ============================================================


def main():

    spark = create_spark_session()

    try:

        print("=" * 60)
        print("UBER LAKEHOUSE - BRONZE INGESTION")
        print("=" * 60)

        print(f"Spark Version: {spark.version}")
        print(f"Target Table: {TABLE_IDENTIFIER}")

        df = read_source_files(spark)

        df = add_metadata(df)

        print("\nSource data preview:")
        df.show(5, truncate=False)

        print(f"\nRecords read: {df.count()}")

        write_bronze_table(df, spark)

        validate_bronze_table(spark)

        print("\nBRONZE INGESTION COMPLETED SUCCESSFULLY!")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
