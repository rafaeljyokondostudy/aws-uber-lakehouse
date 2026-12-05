import json
import sys
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# ============================================================
# CONFIGURATION
# ============================================================

DATABASE = "uber_database"
CATALOG = "uber_catalog"

WAREHOUSE_PATH = "s3://uber-lakehouse-processed/warehouse/"

VALIDATION_OUTPUT_PATH = "s3://uber-lakehouse-processed/validation/gold/"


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

    # Validation functions will be added here.

    spark.stop()


if __name__ == "__main__":
    main()
