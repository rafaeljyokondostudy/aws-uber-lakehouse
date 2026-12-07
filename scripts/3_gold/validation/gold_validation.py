import json
import sys
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
    TimestampType,
    DateType,
    BooleanType,
)

# ============================================================
# CONFIGURATION
# ============================================================

DATABASE = "uber_database"
CATALOG = "AWSDataCatalog"

WAREHOUSE_PATH = "s3://uber-lakehouse-processed/warehouse/"

VALIDATION_OUTPUT_PATH = "s3://uber-lakehouse-processed/validation/gold/"

EXPECTED_TABLES = [
    "gold_fact_uber_rides",
    "gold_dim_date",
    "gold_dim_driver",
    "gold_dim_location",
    "gold_dim_weather",
    "gold_dim_traffic",
    "gold_dim_payment",
    "gold_dim_route",
]

EXPECTED_SCHEMAS = {
    "gold_fact_uber_rides": StructType(
        [
            StructField("record_hash", StringType()),
            StructField("date_key", IntegerType()),
            StructField("driver_key", IntegerType()),
            StructField("start_location_key", IntegerType()),
            StructField("end_location_key", IntegerType()),
            StructField("weather_key", IntegerType()),
            StructField("traffic_key", IntegerType()),
            StructField("payment_key", IntegerType()),
            StructField("route_key", IntegerType()),
            StructField("distance_travelled", DoubleType()),
            StructField("speed", DoubleType()),
            StructField("duration", IntegerType()),
            StructField("fare_amount", DoubleType()),
            StructField("driver_rating", DoubleType()),
            StructField("passenger_count", IntegerType()),
            StructField("_source_file", StringType()),
            StructField("_batch_id", StringType()),
            StructField("_ingestion_timestamp", TimestampType()),
        ]
    ),
    "gold_dim_date": StructType(
        [
            StructField("date_key", IntegerType()),
            StructField("full_date", DateType()),
            StructField("day", IntegerType()),
            StructField("month", IntegerType()),
            StructField("month_name", StringType()),
            StructField("quarter", IntegerType()),
            StructField("year", IntegerType()),
            StructField("day_of_week", StringType()),
            StructField("day_of_week_number", IntegerType()),
            StructField("week_of_year", IntegerType()),
            StructField("is_weekend", BooleanType()),
        ]
    ),
    "gold_dim_driver": StructType(
        [
            StructField("driver_key", IntegerType()),
            StructField("driver_number", IntegerType()),
        ]
    ),
    "gold_dim_location": StructType(
        [
            StructField("location_key", IntegerType()),
            StructField("location_name", StringType()),
        ]
    ),
    "gold_dim_weather": StructType(
        [
            StructField("weather_key", IntegerType()),
            StructField("weather_condition", StringType()),
        ]
    ),
    "gold_dim_traffic": StructType(
        [
            StructField("traffic_key", IntegerType()),
            StructField("traffic_condition", StringType()),
        ]
    ),
    "gold_dim_payment": StructType(
        [
            StructField("payment_key", IntegerType()),
            StructField("payment_method", StringType()),
        ]
    ),
    "gold_dim_route": StructType(
        [
            StructField("route_key", IntegerType()),
            StructField("route_name", StringType()),
        ]
    ),
}

# ============================================================
# SPARK SESSION
# ============================================================


def create_spark_session():

    return (
        SparkSession.builder.appName("GoldLayerValidation")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions." "IcebergSparkSessionExtensions",
        )
        .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(
            f"spark.sql.catalog.{CATALOG}.catalog-impl",
            "org.apache.iceberg.aws.glue.GlueCatalog",
        )
        .config(f"spark.sql.catalog.{CATALOG}.warehouse", WAREHOUSE_PATH)
        .config(
            f"spark.sql.catalog.{CATALOG}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO"
        )
        .getOrCreate()
    )


# ============================================================
# VALIDATION FRAMEWORK
# ============================================================


def create_validation_result(check_name, status, message, details=None):

    return {
        "check_name": check_name,
        "status": status,
        "message": message,
        "details": details or {},
    }


def print_validation_result(result):

    status = result["status"]

    print(f"[{status}] " f"{result['check_name']}: " f"{result['message']}")

    if result["details"]:
        print(json.dumps(result["details"], indent=4, default=str))


def validate_table_existence(spark):

    namespace = f"{CATALOG}.{DATABASE}"

    existing_tables = {
        row.tableName for row in spark.sql(f"SHOW TABLES IN {namespace}").collect()
    }

    missing_tables = [
        table for table in EXPECTED_TABLES if table not in existing_tables
    ]

    if missing_tables:

        return create_validation_result(
            check_name="table_existence",
            status="FAIL",
            message="Some expected Gold tables are missing.",
            details={
                "catalog": CATALOG,
                "database": DATABASE,
                "expected_tables": EXPECTED_TABLES,
                "missing_tables": missing_tables,
            },
        )

    return create_validation_result(
        check_name="table_existence",
        status="PASS",
        message="All expected Gold tables exist.",
        details={
            "catalog": CATALOG,
            "database": DATABASE,
            "total_expected_tables": len(EXPECTED_TABLES),
            "existing_tables": EXPECTED_TABLES,
        },
    )


def inspect_gold_schemas(spark):

    print("\n" + "=" * 60)
    print("GOLD TABLE SCHEMA INSPECTION")
    print("=" * 60)

    for table_name in EXPECTED_TABLES:

        full_table_name = f"{CATALOG}.{DATABASE}.{table_name}"

        print(f"\nTable: {full_table_name}")

        df = spark.table(full_table_name)

        df.printSchema()


def validate_schemas(spark):

    results = []

    for table_name, expected_schema in EXPECTED_SCHEMAS.items():

        full_table_name = f"{CATALOG}.{DATABASE}.{table_name}"

        df = spark.table(full_table_name)

        actual_schema = df.schema

        expected_fields = {
            field.name: field.dataType.simpleString()
            for field in expected_schema.fields
        }

        actual_fields = {
            field.name: field.dataType.simpleString() for field in actual_schema.fields
        }

        expected_columns = set(expected_fields)
        actual_columns = set(actual_fields)

        missing_columns = sorted(expected_columns - actual_columns)

        unexpected_columns = sorted(actual_columns - expected_columns)

        type_mismatches = {}

        for column in expected_columns & actual_columns:

            expected_type = expected_fields[column]
            actual_type = actual_fields[column]

            if expected_type != actual_type:

                type_mismatches[column] = {
                    "expected": expected_type,
                    "actual": actual_type,
                }

        is_valid = (
            not missing_columns and not unexpected_columns and not type_mismatches
        )

        result = create_validation_result(
            check_name=f"schema_validation_{table_name}",
            status="PASS" if is_valid else "FAIL",
            message=(
                "Schema matches the expected definition."
                if is_valid
                else "Schema does not match the expected definition."
            ),
            details={
                "table": full_table_name,
                "missing_columns": missing_columns,
                "unexpected_columns": unexpected_columns,
                "type_mismatches": type_mismatches,
            },
        )

        results.append(result)

        print_validation_result(result)

    return results


# ============================================================
# MAIN
# ============================================================


def main():

    spark = create_spark_session()

    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    print("=" * 60)
    print("GOLD LAYER VALIDATION")
    print("=" * 60)

    print(f"Run ID: {run_id}")
    print(f"Database: {DATABASE}")
    print(f"Catalog: {CATALOG}")

    results = []

    # Table existence validation
    table_result = validate_table_existence(spark)

    results.append(table_result)

    print_validation_result(table_result)

    # Schema validation
    schema_results = validate_schemas(spark)

    results.extend(schema_results)

    spark.stop()


if __name__ == "__main__":
    main()
