import argparse
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# ============================================================
# CONFIGURATION
# ============================================================

DATABASE = "uber_database"
CATALOG = "uber_catalog"

BRONZE_TABLE = f"{CATALOG}.{DATABASE}.bronze_uber_rides"
SILVER_TABLE = f"{CATALOG}.{DATABASE}.silver_uber_rides"
QUARANTINE_TABLE = f"{CATALOG}.{DATABASE}.quarantine_uber_rides"
METRICS_TABLE = f"{CATALOG}.{DATABASE}.data_quality_metrics"

METRICS_PATH = "s3://uber-lakehouse-processed/data-quality/metrics/"

ORIGINAL_COLUMNS = [
    "Date",
    "driver_number",
    "start_point",
    "end_point",
    "distance_travelled",
    "speed",
    "start_time",
    "end_time",
    "driver_rating",
    "fare_amount",
    "weather_conditions",
    "traffic_conditions",
    "payment_method",
    "passenger_count",
    "duration",
    "route_taken",
]

NUMERIC_COLUMNS = {
    "driver_number": "INT",
    "distance_travelled": "DOUBLE",
    "speed": "DOUBLE",
    "driver_rating": "DOUBLE",
    "fare_amount": "DOUBLE",
    "passenger_count": "INT",
    "duration": "INT",
}


# ============================================================
# SPARK SESSION
# ============================================================


def create_spark_session():

    spark = (
        SparkSession.builder.appName("UberLakehouseDataQuality")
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

    return spark


# ============================================================
# HELPERS
# ============================================================


def add_fingerprints(df):

    # Fingerprint using every original source column.
    # This identifies exact duplicate records.

    full_record = F.to_json(F.struct(*[F.col(column) for column in ORIGINAL_COLUMNS]))

    df = df.withColumn("record_hash", F.sha2(full_record, 256))

    # Fingerprint excluding Date.
    # This identifies potential duplicates.

    ride_pattern = F.to_json(
        F.struct(*[F.col(column) for column in ORIGINAL_COLUMNS if column != "Date"])
    )

    df = df.withColumn("ride_pattern_hash", F.sha2(ride_pattern, 256))

    return df


def parse_numeric_columns(df):

    for column, data_type in NUMERIC_COLUMNS.items():

        df = df.withColumn(column, F.expr(f"try_cast(trim(`{column}`) AS {data_type})"))

    return df


def build_quality_errors(df):

    errors = []

    # --------------------------------------------------------
    # Missing values
    # --------------------------------------------------------

    for column in ORIGINAL_COLUMNS:

        errors.append(
            F.when(
                F.col(column).isNull() | (F.trim(F.col(column)) == ""),
                F.lit(f"missing_{column}"),
            )
        )

    # --------------------------------------------------------
    # Invalid date
    # Format: dd/MM/yyyy
    # --------------------------------------------------------

    errors.append(
        F.when(
            F.col("_parsed_date").isNull()
            & F.col("Date").isNotNull()
            & (F.trim(F.col("Date")) != ""),
            F.lit("invalid_date_format"),
        )
    )

    # --------------------------------------------------------
    # Invalid numeric values
    # --------------------------------------------------------

    for column, data_type in NUMERIC_COLUMNS.items():

        invalid_numeric = (
            F.col(column).isNull()
            & F.col(f"_raw_{column}").isNotNull()
            & (F.trim(F.col(f"_raw_{column}")) != "")
        )

        errors.append(F.when(invalid_numeric, F.lit(f"invalid_numeric_{column}")))

    # --------------------------------------------------------
    # Business rules
    # --------------------------------------------------------

    errors.extend(
        [
            F.when(F.col("distance_travelled") <= 0, F.lit("invalid_distance")),
            F.when(F.col("speed") <= 0, F.lit("invalid_speed")),
            F.when(F.col("fare_amount") < 0, F.lit("negative_fare")),
            F.when(
                (F.col("driver_rating") < 1) | (F.col("driver_rating") > 5),
                F.lit("invalid_driver_rating"),
            ),
            F.when(F.col("passenger_count") <= 0, F.lit("invalid_passenger_count")),
            F.when(F.col("duration") <= 0, F.lit("invalid_duration")),
        ]
    )

    return F.filter(F.array(*errors), lambda error: error.isNotNull())


# ============================================================
# DATA QUALITY PROCESSING
# ============================================================


def process_data_quality(spark, run_id):

    print("\nReading Bronze table...")

    bronze = spark.table(BRONZE_TABLE)

    total_records = bronze.count()

    print(f"Bronze records: {total_records}")

    # --------------------------------------------------------
    # Preserve original numeric values for validation
    # --------------------------------------------------------

    for column in NUMERIC_COLUMNS:

        bronze = bronze.withColumn(f"_raw_{column}", F.col(column))

    # --------------------------------------------------------
    # Parse Date
    # --------------------------------------------------------

    bronze = bronze.withColumn(
        "_parsed_date", F.to_date(F.expr("try_to_timestamp(`Date`, 'dd/MM/yyyy')"))
    )

    # --------------------------------------------------------
    # Parse numeric columns
    # --------------------------------------------------------

    bronze = parse_numeric_columns(bronze)

    # --------------------------------------------------------
    # Generate fingerprints
    # --------------------------------------------------------

    bronze = add_fingerprints(bronze)

    # --------------------------------------------------------
    # Duplicate analysis across ALL Bronze records
    # --------------------------------------------------------

    exact_window_all = Window.partitionBy("record_hash")

    pattern_window_all = Window.partitionBy("ride_pattern_hash")

    bronze = bronze.withColumn(
        "_exact_duplicate_count", F.count("*").over(exact_window_all)
    ).withColumn("_potential_duplicate_count", F.count("*").over(pattern_window_all))

    # --------------------------------------------------------
    # Validate records
    # --------------------------------------------------------

    bronze = bronze.withColumn("_quality_errors", build_quality_errors(bronze))

    bronze = bronze.withColumn(
        "_quality_status",
        F.when(F.size("_quality_errors") == 0, F.lit("VALID")).otherwise(
            F.lit("INVALID")
        ),
    )

    bronze = bronze.withColumn("_quality_run_id", F.lit(run_id))

    valid_records = bronze.filter(F.col("_quality_status") == "VALID")

    invalid_records = bronze.filter(F.col("_quality_status") == "INVALID")

    valid_count = valid_records.count()
    invalid_count = invalid_records.count()

    print("\n===== VALIDATION RESULTS =====")

    print(f"Total records: {total_records}")
    print(f"Valid records: {valid_count}")
    print(f"Invalid records: {invalid_count}")

    # ========================================================
    # DUPLICATE ANALYSIS
    # ========================================================

    print("\nAnalyzing duplicates across all Bronze records...")

    # --------------------------------------------------------
    # Exact duplicates
    # --------------------------------------------------------

    exact_duplicate_groups = (
        bronze.filter(F.col("_exact_duplicate_count") > 1)
        .select("record_hash")
        .distinct()
        .count()
    )

    exact_duplicate_excess = (
        bronze.count() - bronze.select("record_hash").distinct().count()
    )

    # --------------------------------------------------------
    # Potential duplicates
    # --------------------------------------------------------

    potential_duplicate_groups = (
        bronze.filter(F.col("_potential_duplicate_count") > 1)
        .select("ride_pattern_hash")
        .distinct()
        .count()
    )

    potential_duplicate_records = bronze.filter(
        F.col("_potential_duplicate_count") > 1
    ).count()

    print("\n===== DUPLICATE RESULTS =====")

    print(f"Exact duplicate groups: {exact_duplicate_groups}")
    print(f"Exact duplicate excess records: {exact_duplicate_excess}")

    print(f"Potential duplicate groups: {potential_duplicate_groups}")

    print(f"Potential duplicate records: {potential_duplicate_records}")

    # ========================================================
    # SILVER
    # ========================================================

    print("\nPreparing Silver records...")

    dedup_window = Window.partitionBy("record_hash").orderBy(
        F.col("_source_file").asc(), F.col("_ingestion_timestamp").asc()
    )

    silver = (
        valid_records.withColumn("_row_number", F.row_number().over(dedup_window))
        .filter(F.col("_row_number") == 1)
        .withColumn("_is_exact_duplicate", F.col("_exact_duplicate_count") > 1)
        .withColumn("_is_potential_duplicate", F.col("_potential_duplicate_count") > 1)
        .withColumn("Date", F.col("_parsed_date"))
        .drop("_row_number", "_parsed_date", "_quality_errors", "_quality_status")
    )

    # Remove helper columns used only for numeric validation.

    silver = silver.drop(*[f"_raw_{column}" for column in NUMERIC_COLUMNS])

    silver_count = silver.count()

    print(f"Silver records: {silver_count}")

    # ========================================================
    # QUARANTINE
    # ========================================================

    print("\nPreparing Quarantine records...")

    quarantine = invalid_records.withColumn(
        "_rejection_reasons", F.concat_ws(",", F.col("_quality_errors"))
    ).drop("_parsed_date", "_quality_status")

    quarantine_count = quarantine.count()

    print(f"Quarantine records: {quarantine_count}")

    # ========================================================
    # METRICS
    # ========================================================

    print("\nCalculating quality metrics...")

    metric_values = [
        ("total_records", total_records),
        ("valid_records", valid_count),
        ("invalid_records", invalid_count),
        ("silver_records", silver_count),
        ("quarantine_records", quarantine_count),
        ("exact_duplicate_groups", exact_duplicate_groups),
        ("exact_duplicate_excess_records", exact_duplicate_excess),
        ("potential_duplicate_groups", potential_duplicate_groups),
        ("potential_duplicate_records", potential_duplicate_records),
    ]

    # Missing-value metrics per original column.

    missing_expressions = [
        F.sum(
            F.when(F.col(column).isNull() | (F.trim(F.col(column)) == ""), 1).otherwise(
                0
            )
        ).alias(column)
        for column in ORIGINAL_COLUMNS
    ]

    missing_results = bronze.agg(*missing_expressions).first().asDict()

    for column, value in missing_results.items():

        metric_values.append((f"missing_{column}", int(value or 0)))

    # Rejection-reason counts.

    rejection_counts = (
        invalid_records.select(F.explode("_quality_errors").alias("reason"))
        .groupBy("reason")
        .count()
        .collect()
    )

    for row in rejection_counts:

        metric_values.append((f"rejected_{row['reason']}", row["count"]))

    # Create metrics DataFrame.

    metrics = spark.createDataFrame(
        [(name, int(value), run_id) for name, value in metric_values],
        schema=["metric_name", "metric_value", "run_id"],
    )

    metrics = metrics.withColumn("created_at", F.current_timestamp())

    # ========================================================
    # WRITE OUTPUTS
    # ========================================================

    print("\nWriting Iceberg tables...")

    silver.writeTo(SILVER_TABLE).using("iceberg").createOrReplace()

    quarantine.writeTo(QUARANTINE_TABLE).using("iceberg").createOrReplace()

    # Append metrics to preserve execution history.

    if spark.catalog.tableExists(METRICS_TABLE):

        metrics.writeTo(METRICS_TABLE).append()

    else:

        metrics.writeTo(METRICS_TABLE).using("iceberg").create()

    # --------------------------------------------------------
    # Save metrics as JSON in S3
    # --------------------------------------------------------

    metrics_path = f"{METRICS_PATH}run_id={run_id}/"

    metrics.write.mode("overwrite").json(metrics_path)

    # ========================================================
    # FINAL REPORT
    # ========================================================

    print("\n===================================")
    print("DATA QUALITY JOB COMPLETED")
    print("===================================")

    print(f"Run ID: {run_id}")
    print(f"Bronze: {total_records}")
    print(f"Valid: {valid_count}")
    print(f"Invalid: {invalid_count}")
    print(f"Silver: {silver_count}")
    print(f"Quarantine: {quarantine_count}")

    print(f"Metrics: {METRICS_TABLE}")
    print(f"JSON: {metrics_path}")

    print("===================================")


# ============================================================
# MAIN
# ============================================================


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument("--run-id", default=None)

    args = parser.parse_args()

    run_id = args.run_id or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    spark = create_spark_session()

    try:

        process_data_quality(spark, run_id)

    finally:

        spark.stop()


if __name__ == "__main__":

    main()
