from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType
import json

# ============================================================
# CONFIGURATION
# ============================================================

CATALOG = "uber_catalog"
DATABASE = "uber_database"
TABLE = "bronze_uber_rides"

TABLE_IDENTIFIER = f"{CATALOG}.{DATABASE}.{TABLE}"

REPORT_PATH = "s3://uber-lakehouse-processed/" "data-quality/profiling/"

DUPLICATES_PATH = "s3://uber-lakehouse-processed/" "data-quality/duplicate-groups/"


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

NUMERIC_COLUMNS = [
    "driver_number",
    "distance_travelled",
    "speed",
    "driver_rating",
    "fare_amount",
    "passenger_count",
    "duration",
]

CATEGORICAL_COLUMNS = [
    "weather_conditions",
    "traffic_conditions",
    "payment_method",
    "route_taken",
]


# ============================================================
# SPARK SESSION
# ============================================================


def create_spark_session():

    return (
        SparkSession.builder.appName("UberLakehouse-Data-Profiling")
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
# REPORT HELPERS
# ============================================================


def add_metric(report, category, metric, value):

    report.append({"category": category, "metric": metric, "value": str(value)})


def count_condition(df, condition):

    return df.filter(condition).count()


# ============================================================
# DATA PROFILING
# ============================================================


def profile_data(df):

    report = []

    total_records = df.count()

    print(f"\nTotal records: {total_records}")

    add_metric(report, "general", "total_records", total_records)

    # --------------------------------------------------------
    # 1. COMPLETENESS
    # --------------------------------------------------------

    print("\n===== COMPLETENESS =====")

    for column in ORIGINAL_COLUMNS:

        missing_count = count_condition(
            df, F.col(column).isNull() | (F.trim(F.col(column)) == "")
        )

        add_metric(report, "completeness", f"{column}_missing_count", missing_count)

        print(f"{column}: {missing_count} missing values")

    # --------------------------------------------------------
    # 2. NUMERIC PROFILING
    # --------------------------------------------------------

    print("\n===== NUMERIC PROFILING =====")

    for column in NUMERIC_COLUMNS:

        numeric_value = F.expr(f"try_cast(trim(`{column}`) AS DOUBLE)")

        profiled = df.select(numeric_value.alias("numeric_value"))

        stats = profiled.agg(
            F.sum(F.when(F.col("numeric_value").isNull(), 1).otherwise(0)).alias(
                "invalid_count"
            ),
            F.min("numeric_value").alias("minimum"),
            F.max("numeric_value").alias("maximum"),
            F.avg("numeric_value").alias("average"),
        ).first()

        add_metric(report, "numeric", f"{column}_invalid_count", stats["invalid_count"])

        add_metric(report, "numeric", f"{column}_minimum", stats["minimum"])

        add_metric(report, "numeric", f"{column}_maximum", stats["maximum"])

        add_metric(report, "numeric", f"{column}_average", stats["average"])

        print(
            f"{column}: "
            f"min={stats['minimum']}, "
            f"max={stats['maximum']}, "
            f"avg={stats['average']}, "
            f"invalid={stats['invalid_count']}"
        )

    # --------------------------------------------------------
    # 3. BUSINESS RULE PROFILING
    # --------------------------------------------------------

    print("\n===== BUSINESS RULES =====")

    rules = {
        "negative_distance": (F.expr("try_cast(distance_travelled AS DOUBLE)") < 0),
        "negative_speed": (F.expr("try_cast(speed AS DOUBLE)") < 0),
        "negative_fare": (F.expr("try_cast(fare_amount AS DOUBLE)") < 0),
        "invalid_driver_rating": (
            (F.expr("try_cast(driver_rating AS DOUBLE)") < 1)
            | (F.expr("try_cast(driver_rating AS DOUBLE)") > 5)
        ),
        "invalid_passenger_count": (F.expr("try_cast(passenger_count AS INT)") <= 0),
    }

    for rule_name, condition in rules.items():

        rule_count = count_condition(df, condition)

        add_metric(report, "business_rules", rule_name, rule_count)

        print(f"{rule_name}: {rule_count}")

    # --------------------------------------------------------
    # 4. EXACT DUPLICATE DETECTION
    # --------------------------------------------------------

    print("\n===== DUPLICATE DETECTION =====")

    duplicate_groups = (
        df.groupBy(*ORIGINAL_COLUMNS)
        .agg(F.count("*").alias("occurrences"))
        .filter(F.col("occurrences") > 1)
    )

    duplicate_group_count = duplicate_groups.count()

    excess_duplicates = duplicate_groups.agg(
        F.sum(F.col("occurrences") - 1).alias("excess_duplicates")
    ).first()["excess_duplicates"]

    excess_duplicates = excess_duplicates or 0

    add_metric(report, "duplicates", "exact_duplicate_groups", duplicate_group_count)

    add_metric(report, "duplicates", "excess_duplicate_records", excess_duplicates)

    print(f"Duplicate groups: {duplicate_group_count}")
    print(f"Excess duplicate records: {excess_duplicates}")

    # Save duplicate groups for investigation.

    (duplicate_groups.write.mode("overwrite").parquet(DUPLICATES_PATH))

    # --------------------------------------------------------
    # 5. CATEGORICAL PROFILING
    # --------------------------------------------------------

    print("\n===== CATEGORICAL PROFILING =====")

    for column in CATEGORICAL_COLUMNS:

        distinct_count = df.select(F.trim(F.col(column))).distinct().count()

        top_values = (
            df.groupBy(column).count().orderBy(F.desc("count")).limit(10).collect()
        )

        distributions = [
            {"value": row[column], "count": row["count"]} for row in top_values
        ]

        add_metric(report, "categorical", f"{column}_distinct_count", distinct_count)

        add_metric(
            report, "categorical", f"{column}_top_values", json.dumps(distributions)
        )

        print(f"\n{column}:")
        for item in distributions:
            print(item)

    # --------------------------------------------------------
    # 6. SOURCE FILE DISTRIBUTION
    # --------------------------------------------------------

    print("\n===== SOURCE FILE DISTRIBUTION =====")

    source_counts = df.groupBy("_source_file").count().collect()

    for row in source_counts:

        filename = row["_source_file"]
        count = row["count"]

        add_metric(report, "source_files", filename, count)

        print(f"{filename}: {count}")

    return report


# ============================================================
# SAVE REPORT
# ============================================================


def save_report(spark, report):

    schema = StructType(
        [
            StructField("category", StringType(), False),
            StructField("metric", StringType(), False),
            StructField("value", StringType(), True),
        ]
    )

    report_df = spark.createDataFrame(
        [(item["category"], item["metric"], item["value"]) for item in report], schema
    )

    (report_df.write.mode("overwrite").json(REPORT_PATH))

    print(f"\nProfiling report saved to: {REPORT_PATH}")


# ============================================================
# MAIN
# ============================================================


def main():

    spark = create_spark_session()

    try:

        print("=" * 60)
        print("UBER LAKEHOUSE - DATA PROFILING")
        print("=" * 60)

        print(f"Spark Version: {spark.version}")

        bronze_df = spark.table(TABLE_IDENTIFIER)

        report = profile_data(bronze_df)

        save_report(spark, report)

        print("\nDATA PROFILING COMPLETED SUCCESSFULLY!")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
