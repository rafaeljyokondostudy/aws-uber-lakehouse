import json
import sys
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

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

    table_result = validate_table_existence(spark)

    results.append(table_result)

    print_validation_result(table_result)

    spark.stop()


if __name__ == "__main__":
    main()
