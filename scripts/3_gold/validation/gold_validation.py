import json
import sys
from datetime import datetime, timezone
import boto3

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

DIMENSION_CONFIG = {
    "gold_dim_date": {"key_column": "date_key", "business_column": "full_date"},
    "gold_dim_driver": {"key_column": "driver_key", "business_column": "driver_number"},
    "gold_dim_location": {
        "key_column": "location_key",
        "business_column": "location_name",
    },
    "gold_dim_weather": {
        "key_column": "weather_key",
        "business_column": "weather_condition",
    },
    "gold_dim_traffic": {
        "key_column": "traffic_key",
        "business_column": "traffic_condition",
    },
    "gold_dim_payment": {
        "key_column": "payment_key",
        "business_column": "payment_method",
    },
    "gold_dim_route": {"key_column": "route_key", "business_column": "route_name"},
}

FOREIGN_KEY_CONFIG = {
    "date_key": {"dimension_table": "gold_dim_date", "dimension_key": "date_key"},
    "driver_key": {"dimension_table": "gold_dim_driver", "dimension_key": "driver_key"},
    "start_location_key": {
        "dimension_table": "gold_dim_location",
        "dimension_key": "location_key",
    },
    "end_location_key": {
        "dimension_table": "gold_dim_location",
        "dimension_key": "location_key",
    },
    "weather_key": {
        "dimension_table": "gold_dim_weather",
        "dimension_key": "weather_key",
    },
    "traffic_key": {
        "dimension_table": "gold_dim_traffic",
        "dimension_key": "traffic_key",
    },
    "payment_key": {
        "dimension_table": "gold_dim_payment",
        "dimension_key": "payment_key",
    },
    "route_key": {"dimension_table": "gold_dim_route", "dimension_key": "route_key"},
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


def validate_dimension_keys(spark):

    results = []

    for table_name, config in DIMENSION_CONFIG.items():

        full_table_name = f"{CATALOG}.{DATABASE}.{table_name}"

        key_column = config["key_column"]
        business_column = config["business_column"]

        df = spark.table(full_table_name)

        # ----------------------------------------------------
        # 1. Count total records
        # ----------------------------------------------------

        total_records = df.count()

        # ----------------------------------------------------
        # 2. Check null keys
        # ----------------------------------------------------

        null_keys = df.filter(F.col(key_column).isNull()).count()

        # ----------------------------------------------------
        # 3. Check non-positive keys
        # ----------------------------------------------------

        non_positive_keys = df.filter(F.col(key_column) <= 0).count()

        # ----------------------------------------------------
        # 4. Check duplicate surrogate keys
        # ----------------------------------------------------

        duplicate_keys = (
            df.groupBy(key_column).count().filter(F.col("count") > 1).count()
        )

        # ----------------------------------------------------
        # 5. Check null business values
        # ----------------------------------------------------

        null_business_values = df.filter(F.col(business_column).isNull()).count()

        # ----------------------------------------------------
        # 6. Check duplicate business values
        # ----------------------------------------------------

        duplicate_business_values = (
            df.groupBy(business_column).count().filter(F.col("count") > 1).count()
        )

        # ----------------------------------------------------
        # 7. Determine validation status
        # ----------------------------------------------------

        is_valid = (
            null_keys == 0
            and non_positive_keys == 0
            and duplicate_keys == 0
            and null_business_values == 0
            and duplicate_business_values == 0
        )

        result = create_validation_result(
            check_name=f"dimension_key_validation_{table_name}",
            status="PASS" if is_valid else "FAIL",
            message=(
                "Dimension key validation passed."
                if is_valid
                else "Dimension key validation failed."
            ),
            details={
                "table": full_table_name,
                "total_records": total_records,
                "key_column": key_column,
                "null_keys": null_keys,
                "non_positive_keys": non_positive_keys,
                "duplicate_keys": duplicate_keys,
                "business_column": business_column,
                "null_business_values": null_business_values,
                "duplicate_business_values": duplicate_business_values,
            },
        )

        results.append(result)

        print_validation_result(result)

    return results


def validate_referential_integrity(spark):

    results = []

    fact_table = f"{CATALOG}.{DATABASE}.gold_fact_uber_rides"

    fact_df = spark.table(fact_table)

    for fact_fk, config in FOREIGN_KEY_CONFIG.items():

        dimension_table = config["dimension_table"]
        dimension_key = config["dimension_key"]

        dimension_full_name = f"{CATALOG}.{DATABASE}.{dimension_table}"

        dimension_df = (
            spark.table(dimension_full_name).select(F.col(dimension_key)).distinct()
        )

        # ----------------------------------------------------
        # 1. Count null foreign keys
        # ----------------------------------------------------

        null_fk_count = fact_df.filter(F.col(fact_fk).isNull()).count()

        # ----------------------------------------------------
        # 2. Find orphan records
        # ----------------------------------------------------

        fact_alias = fact_df.alias("fact")
        dimension_alias = dimension_df.alias("dimension")

        orphan_records = (
            fact_alias.join(
                dimension_alias,
                F.col(f"fact.{fact_fk}") == F.col(f"dimension.{dimension_key}"),
                "left_anti",
            )
            .filter(F.col(f"fact.{fact_fk}").isNotNull())
            .count()
        )

        # ----------------------------------------------------
        # 3. Determine validation status
        # ----------------------------------------------------

        is_valid = null_fk_count == 0 and orphan_records == 0

        result = create_validation_result(
            check_name=f"referential_integrity_{fact_fk}",
            status="PASS" if is_valid else "FAIL",
            message=(
                "Foreign key references are valid."
                if is_valid
                else "Foreign key validation failed."
            ),
            details={
                "fact_table": fact_table,
                "fact_foreign_key": fact_fk,
                "dimension_table": dimension_full_name,
                "dimension_key": dimension_key,
                "null_foreign_keys": null_fk_count,
                "orphan_records": orphan_records,
            },
        )

        results.append(result)

        print_validation_result(result)

    return results


def validate_fact_grain(spark):
    fact_table = f"{CATALOG}.{DATABASE}.gold_fact_uber_rides"
    silver_table = f"{CATALOG}.{DATABASE}.silver_uber_rides"

    fact_df = spark.table(fact_table)
    silver_df = spark.table(silver_table)

    # Basic fact table checks
    total_records = fact_df.count()

    null_hashes = fact_df.filter(F.col("record_hash").isNull()).count()

    duplicate_hashes = (
        fact_df.groupBy("record_hash").count().filter(F.col("count") > 1).count()
    )

    # Compare the record hashes between Silver and Gold.
    fact_hashes = fact_df.select("record_hash").distinct()

    silver_hashes = silver_df.select("record_hash").distinct()

    missing_from_gold = silver_hashes.join(
        fact_hashes, on="record_hash", how="left_anti"
    ).count()

    unexpected_in_gold = fact_hashes.join(
        silver_hashes, on="record_hash", how="left_anti"
    ).count()

    is_valid = (
        null_hashes == 0
        and duplicate_hashes == 0
        and missing_from_gold == 0
        and unexpected_in_gold == 0
        and total_records == silver_df.count()
    )

    result = create_validation_result(
        check_name="fact_grain_validation",
        status="PASS" if is_valid else "FAIL",
        message=(
            "Fact grain validation passed."
            if is_valid
            else "Fact grain validation failed."
        ),
        details={
            "fact_table": fact_table,
            "silver_table": silver_table,
            "total_fact_records": total_records,
            "total_silver_records": silver_df.count(),
            "null_record_hashes": null_hashes,
            "duplicate_record_hash_groups": duplicate_hashes,
            "records_missing_from_gold": missing_from_gold,
            "unexpected_records_in_gold": unexpected_in_gold,
        },
    )

    print_validation_result(result)

    return [result]


def validate_fact_measures(spark):
    fact_table = f"{CATALOG}.{DATABASE}.gold_fact_uber_rides"
    silver_table = f"{CATALOG}.{DATABASE}.silver_uber_rides"

    fact_df = spark.table(fact_table).alias("fact")
    silver_df = spark.table(silver_table).alias("silver")

    measures = {
        "distance_travelled": "double",
        "speed": "double",
        "duration": "integer",
        "fare_amount": "double",
        "driver_rating": "double",
        "passenger_count": "integer",
    }

    tolerance = 1e-9

    joined_df = silver_df.join(
        fact_df, F.col("silver.record_hash") == F.col("fact.record_hash"), "inner"
    )

    mismatch_counts = {}

    for column_name, data_type in measures.items():

        silver_value = F.col(f"silver.{column_name}")
        fact_value = F.col(f"fact.{column_name}")

        if data_type == "double":
            mismatch_condition = (silver_value.isNull() != fact_value.isNull()) | (
                silver_value.isNotNull()
                & fact_value.isNotNull()
                & (F.abs(silver_value - fact_value) > tolerance)
            )

        else:
            mismatch_condition = ~silver_value.eqNullSafe(fact_value)

        mismatch_count = joined_df.filter(mismatch_condition).count()

        mismatch_counts[column_name] = mismatch_count

    total_mismatched_records = joined_df.filter(
        F.expr(
            " OR ".join(
                [
                    (
                        (f"NOT (silver.{column_name} <=> " f"fact.{column_name})")
                        if data_type == "integer"
                        else (
                            f"(silver.{column_name} IS NULL AND "
                            f"fact.{column_name} IS NOT NULL) OR "
                            f"(silver.{column_name} IS NOT NULL AND "
                            f"fact.{column_name} IS NULL) OR "
                            f"(silver.{column_name} IS NOT NULL AND "
                            f"fact.{column_name} IS NOT NULL AND "
                            f"ABS(silver.{column_name} - "
                            f"fact.{column_name}) > {tolerance})"
                        )
                    )
                    for column_name, data_type in measures.items()
                ]
            )
        )
    ).count()

    is_valid = (
        all(count == 0 for count in mismatch_counts.values())
        and total_mismatched_records == 0
    )

    result = create_validation_result(
        check_name="fact_measure_validation",
        status="PASS" if is_valid else "FAIL",
        message=(
            "Fact measures match Silver."
            if is_valid
            else "Fact measure validation failed."
        ),
        details={
            "fact_table": fact_table,
            "silver_table": silver_table,
            "comparison_method": "record_hash",
            "floating_point_tolerance": tolerance,
            "measure_mismatches": mismatch_counts,
            "total_mismatched_records": total_mismatched_records,
        },
    )

    print_validation_result(result)

    return [result]


def validate_fact_business_rules(spark):
    fact_table = f"{CATALOG}.{DATABASE}.gold_fact_uber_rides"
    fact_df = spark.table(fact_table)

    checks = {
        "invalid_distance_travelled": F.col("distance_travelled") <= 0,
        "invalid_speed": F.col("speed") <= 0,
        "invalid_duration": F.col("duration") <= 0,
        "invalid_fare_amount": F.col("fare_amount") < 0,
        "invalid_driver_rating": (
            (F.col("driver_rating") < 1) | (F.col("driver_rating") > 5)
        ),
        "invalid_passenger_count": F.col("passenger_count") <= 0,
    }

    violations = {}

    for check_name, condition in checks.items():
        violations[check_name] = fact_df.filter(
            condition | F.col(check_name.replace("invalid_", "")).isNull()
        ).count()

    lineage_columns = ["_source_file", "_batch_id", "_ingestion_timestamp"]

    lineage_nulls = {
        column_name: (fact_df.filter(F.col(column_name).isNull()).count())
        for column_name in lineage_columns
    }

    total_records = fact_df.count()

    total_violations = sum(violations.values())
    total_lineage_nulls = sum(lineage_nulls.values())

    is_valid = total_violations == 0 and total_lineage_nulls == 0

    result = create_validation_result(
        check_name="fact_business_rules_and_lineage",
        status="PASS" if is_valid else "FAIL",
        message=(
            "Business rules and lineage validation passed."
            if is_valid
            else "Business rules or lineage validation failed."
        ),
        details={
            "fact_table": fact_table,
            "total_records": total_records,
            "business_rule_violations": violations,
            "lineage_null_values": lineage_nulls,
        },
    )

    print_validation_result(result)

    return [result]


def write_validation_report(run_id, results):

    passed_checks = sum(result["status"] == "PASS" for result in results)

    failed_checks = sum(result["status"] == "FAIL" for result in results)

    error_checks = sum(result["status"] == "ERROR" for result in results)

    total_checks = len(results)

    overall_status = "PASS" if failed_checks == 0 and error_checks == 0 else "FAIL"

    report = {
        "run_id": run_id,
        "validation_timestamp": datetime.now(timezone.utc).isoformat(),
        "database": DATABASE,
        "catalog": CATALOG,
        "overall_status": overall_status,
        "total_checks": total_checks,
        "passed_checks": passed_checks,
        "failed_checks": failed_checks,
        "error_checks": error_checks,
        "results": results,
    }

    report_json = json.dumps(report, indent=4, default=str)

    bucket = "uber-lakehouse-processed"

    key = f"validation/gold/" f"run_id={run_id}/" f"gold_validation_report.json"

    s3 = boto3.client("s3")

    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=report_json.encode("utf-8"),
        ContentType="application/json",
    )

    print("\n" + "=" * 60)
    print("GOLD VALIDATION SUMMARY")
    print("=" * 60)

    print(f"Overall status: {overall_status}")
    print(f"Total checks: {total_checks}")
    print(f"Passed: {passed_checks}")
    print(f"Failed: {failed_checks}")
    print(f"Errors: {error_checks}")

    print("\nValidation report successfully written:")
    print(f"s3://{bucket}/{key}")

    return overall_status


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
    print_validation_result(table_result)

    results.append(table_result)

    # Schema validation
    schema_results = validate_schemas(spark)
    results.extend(schema_results)

    # Dimension key validation
    dimension_results = validate_dimension_keys(spark)
    results.extend(dimension_results)

    # Referential integrity validation
    referential_results = validate_referential_integrity(spark)
    results.extend(referential_results)

    # Fact grain validation
    fact_grain_results = validate_fact_grain(spark)
    results.extend(fact_grain_results)

    # Fact measures validation
    measure_results = validate_fact_measures(spark)
    results.extend(measure_results)

    # Fact business rules validation
    business_results = validate_fact_business_rules(spark)
    results.extend(business_results)

    overall_status = write_validation_report(run_id, results)

    spark.stop()

    if overall_status != "PASS":
        raise RuntimeError(
            "Gold layer validation failed. " "Check the validation report in S3."
        )


if __name__ == "__main__":
    main()
