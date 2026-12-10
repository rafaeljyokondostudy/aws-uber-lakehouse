# Uber Serverless Lakehouse

A serverless batch data engineering project built with **AWS EMR Serverless, Apache Spark, Apache Iceberg, Amazon S3, and AWS Glue**.

The project implements a lakehouse architecture that ingests raw Uber rides data, performs data quality checks, separates valid and invalid records, builds a dimensional Gold layer, and provides analytical queries using SQL and PySpark DataFrames.

## Table of Contents

- [Project Overview](#project-overview)
- [Architecture](#architecture)
- [Technology Stack](#technology-stack)
- [AWS Infrastructure](#aws-infrastructure)
- [Dataset](#dataset)
- [Data Pipeline](#data-pipeline)
- [Data Quality](#data-quality)
- [Gold Data Model](#gold-data-model)
- [Gold Validation](#gold-validation)
- [Analytics](#analytics)
- [Project Structure](#project-structure)
- [Execution Order](#execution-order)
- [Key Design Decisions](#key-design-decisions)
- [Known Limitations](#known-limitations)
- [Future Improvements](#future-improvements)

## Project Overview

The objective is to build a serverless lakehouse batch pipeline that transforms raw CSV data into structured, validated, and analytics-ready datasets.

The pipeline follows a Medallion Architecture:

- **Bronze:** Preserves the original source records and ingestion metadata.
- **Silver:** Contains validated, typed, and deduplicated records.
- **Gold:** Contains a dimensional model designed for analytical workloads.

A separate Data Quality stage evaluates the Bronze data before Silver transformation. Invalid records are quarantined, while quality metrics are recorded for traceability.

The final Gold layer uses a star schema and supports three analytical perspectives:

1. Driver Performance
2. Route Analytics
3. Daily Analytics

Each analytical perspective is implemented using both SQL and PySpark DataFrames.

## Architecture

```text
                    Amazon S3
                  Raw CSV Files
                        |
                        v
                AWS EMR Serverless
                        |
                        v
                 BRONZE LAYER
                Apache Iceberg
                        |
                        v
                 DATA QUALITY
              Profiling and Validation
                        |
               +--------+--------+
               |                 |
               v                 v
          SILVER LAYER      QUARANTINE
          Valid Records     Invalid Records
               |
               v
             GOLD LAYER
          Star Schema Model
               |
       +-------+-------+
       |       |       |
       v       v       v
     Driver  Route   Daily
   Analytics Analytics Analytics
       |       |       |
       +-------+-------+
               |
               v
         SQL / PySpark
```

### Storage and Metadata

Amazon S3 stores:

- Raw CSV files.
- Iceberg warehouse data.
- Data quality metrics.
- Quarantined records.
- Validation reports.

AWS Glue Data Catalog stores the metadata required to discover and query the Iceberg tables.

## Technology Stack

| Technology | Purpose |
|---|---|
| Amazon S3 | Object storage |
| AWS EMR Serverless | Serverless Spark execution |
| Apache Spark 4.0.2 | Distributed data processing |
| PySpark | Data transformation and analytics |
| Apache Iceberg 1.10.1 | Lakehouse table format |
| AWS Glue Data Catalog | Table metadata management |
| SQL | Analytical queries |
| Python | Pipeline implementation |

Runtime environment:

- AWS Region: `us-east-2`
- EMR Release: `8.0`
- Spark: `4.0.2`
- Iceberg: `1.10.1`
- Java: `17`

## AWS Infrastructure

### S3 Buckets

| Bucket | Purpose |
|---|---|
| `uber-lakehouse-raw` | Raw source files |
| `uber-lakehouse-code` | Python scripts |
| `uber-lakehouse-processed` | Iceberg warehouse and pipeline outputs |

### Glue Data Catalog

Database:

`uber_database`

Catalog:

`AWSDataCatalog`

The Iceberg warehouse is stored at:

`s3://uber-lakehouse-processed/warehouse/`

### IAM

The EMR execution role is:

`UberLakehouseEMRExecutionRole`

It provides the permissions required to access S3 and AWS Glue.

## Dataset

The project uses three CSV files containing Uber rides data:

```text
data-1.csv
data-2.csv
data-3.csv
```

Source location:

`s3://uber-lakehouse-raw/data/`

Each file contains 1,000 records, resulting in 3,000 raw records.

### Source Columns

| Column | Description |
|---|---|
| Date | Ride date |
| driver_number | Driver identifier |
| start_point | Starting location |
| end_point | Destination |
| distance_travelled | Distance in kilometres |
| speed | Speed in kilometres per hour |
| start_time | Ride start time |
| end_time | Ride end time |
| driver_rating | Driver rating |
| fare_amount | Ride fare |
| weather_conditions | Weather conditions |
| traffic_conditions | Traffic conditions |
| payment_method | Payment method |
| passenger_count | Number of passengers |
| duration | Ride duration in seconds |
| route_taken | Route type |

The source data is synthetic and contains several limitations, discussed later.

## Data Pipeline

### 1. Bronze Layer

Table:

`bronze_uber_rides`

The Bronze layer stores all 3,000 original records.

Original source columns are initially preserved as strings to avoid losing information during ingestion.

Additional metadata columns:

- `_source_file`
- `_ingestion_timestamp`
- `_batch_id`
- `_corrupt_record`

Bronze does not perform deduplication or remove invalid records.

### 2. Data Profiling

The profiling process examines:

- Total records.
- Missing values.
- Numeric distributions.
- Minimum and maximum values.
- Duplicate patterns.
- Potential data quality issues.

Profiling outputs are stored in S3.

### 3. Data Quality

The Data Quality stage validates the Bronze records before Silver transformation.

Checks include:

- Missing values.
- Invalid numeric values.
- Invalid distances and speeds.
- Invalid fares.
- Invalid driver ratings.
- Invalid passenger counts.
- Invalid durations.
- Duplicate records.

Two SHA-256 fingerprints are generated:

- `record_hash`: Identifies identical source records.
- `ride_pattern_hash`: Identifies records with matching attributes when the date is excluded.

Exact duplicates are removed from Silver.

Potential duplicates are retained and flagged because the source data does not provide a reliable business key.

Invalid records are written to Quarantine with rejection reasons.

### 4. Silver Layer

Table:

`silver_uber_rides`

Silver contains validated and typed records.

The transformation includes:

- Date parsing using `dd/MM/yyyy`.
- Numeric type conversion.
- Business rule validation.
- Exact duplicate removal.
- Potential duplicate identification.
- Data quality metadata.

### 5. Quarantine

Invalid records are stored separately.

Table:

`quarantine_uber_rides`

Each quarantined record contains its rejection reason.

This preserves invalid source data for investigation rather than silently discarding it.

### 6. Gold Layer

The Gold layer transforms Silver records into a dimensional model designed for analytical workloads.

It consists of one fact table and seven dimensions.

## Data Quality Results

The successful Data Quality run produced the following results:

| Metric | Result |
|---|---:|
| Bronze records | 3,000 |
| Valid records | 2,991 |
| Invalid records | 9 |
| Exact duplicate groups | 1,000 |
| Exact duplicate excess records | 1,000 |
| Potential duplicate groups | 1,000 |
| Potential duplicate records | 3,000 |
| Silver records | 1,994 |
| Quarantine records | 9 |

All nine rejected records had an invalid duration of zero seconds.

The Silver table retains potential duplicates because records with different dates are not necessarily identical business events.

Quality metrics are stored in:

`uber_catalog.uber_database.data_quality_metrics`

JSON metrics are also written to:

`s3://uber-lakehouse-processed/data-quality/metrics/`

## Gold Data Model

The Gold layer follows a star schema.

### Fact Table

`gold_fact_uber_rides`

Grain:

One row represents one valid, exact-deduplicated source record.

Measures:

- `distance_travelled`
- `speed`
- `duration`
- `fare_amount`
- `driver_rating`
- `passenger_count`

Dimension foreign keys:

- `date_key`
- `driver_key`
- `start_location_key`
- `end_location_key`
- `weather_key`
- `traffic_key`
- `payment_key`
- `route_key`

Lineage attributes:

- `record_hash`
- `_source_file`
- `_batch_id`
- `_ingestion_timestamp`

### Dimension Tables

| Dimension | Table |
|---|---|
| Date | `gold_dim_date` |
| Driver | `gold_dim_driver` |
| Location | `gold_dim_location` |
| Weather | `gold_dim_weather` |
| Traffic | `gold_dim_traffic` |
| Payment | `gold_dim_payment` |
| Route | `gold_dim_route` |

The location dimension is role-playing: it is referenced twice by the fact table to represent starting and ending locations.

## Gold Validation

A separate validation job checks the completed Gold model.

The validation process includes:

1. Table existence.
2. Schema validation.
3. Dimension key validation.
4. Referential integrity.
5. Fact grain validation.
6. Fact measure reconciliation against Silver.
7. Business rule validation.
8. Data lineage validation.

### Latest Validation Results

| Metric | Result |
|---|---:|
| Total checks | 27 |
| Passed | 27 |
| Failed | 0 |
| Errors | 0 |
| Overall status | PASS |

The validation report is stored in S3:

`s3://uber-lakehouse-processed/validation/gold/`

Each execution receives a unique run ID, preserving historical validation reports for traceability and troubleshooting.

## Analytics

Three analytical perspectives were implemented using both SQL and PySpark DataFrames.

### 1. Driver Performance

Analyzes driver-level performance.

Metrics include:

- Total rides.
- Total revenue.
- Average fare.
- Total distance.
- Average distance.
- Average speed.
- Average duration.
- Average driver rating.
- Revenue per kilometre.

Example findings:

- Driver 1 generated the highest revenue.
- Driver 5 completed the most rides.
- Driver 8 had the highest average rating.

### 2. Route Analytics

Analyzes performance by route type.

Metrics include:

- Total rides.
- Total revenue.
- Average fare.
- Total distance.
- Average distance.
- Average speed.
- Average duration.
- Average driver rating.
- Revenue per kilometre.

Example findings:

- City streets generated the highest total revenue.
- Highway rides had the highest average speed.
- Highway rides had the lowest revenue per kilometre.

### 3. Daily Analytics

Analyzes ride activity and revenue by date.

Metrics include:

- Total rides.
- Total revenue.
- Average fare.
- Total distance.
- Average distance.
- Average speed.
- Average duration.
- Average driver rating.

The SQL and PySpark implementations produced matching results for both available dates.

### Analytical Implementation

Each perspective has two implementations:

- SQL queries.
- PySpark DataFrame transformations.

The analytics are maintained as scripts and queries rather than additional Gold tables.

## Project Structure

```text
aws-uber-lakehouse/
│
├── data/
│   ├── data-1.csv
│   ├── data-2.csv
│   └── data-3.csv
│
├── query/
│   ├── pyspark/
│   │   ├── daily_analytics.py
│   │   ├── driver_analytics.py
│   │   └── route_analytics.py
│   │
│   └── sql/
│       ├── daily_analytics.sql
│       ├── driver_analytics.sql
│       └── route_analytics.sql
│
├── scripts/
│   ├── 1_bronze/
│   │   └── bronze_ingestion.py
│   │
│   ├── 2_silver/
│   │   ├── data_profiling.py
│   │   └── data_quality.py
│   │
│   ├── 3_gold/
│   │   ├── dimension/
│   │   │   ├── gold_dim_date.py
│   │   │   ├── gold_dim_driver.py
│   │   │   ├── gold_dim_location.py
│   │   │   ├── gold_dim_payment.py
│   │   │   ├── gold_dim_route.py
│   │   │   ├── gold_dim_traffic.py
│   │   │   └── gold_dim_weather.py
│   │   │
│   │   ├── fact/
│   │   │   └── gold_fact_uber_rides.py
│   │   │
│   │   └── validation/
│   │       └── gold_validation.py
│   │
│   └── tests/
│       ├── iceberg_smoke_test.py
│       └── smoke_test.py
│
├── LICENSE
└── README.md
```

### Directory Responsibilities

| Directory | Responsibility |
|---|---|
| `data/` | Source CSV datasets |
| `query/sql/` | SQL analytical queries |
| `query/pyspark/` | PySpark DataFrame analytics |
| `scripts/1_bronze/` | Raw data ingestion |
| `scripts/2_silver/` | Data profiling and quality processing |
| `scripts/3_gold/dimension/` | Gold dimension creation |
| `scripts/3_gold/fact/` | Gold fact table creation |
| `scripts/3_gold/validation/` | Gold validation |
| `scripts/tests/` | Infrastructure and Iceberg smoke tests |
## Execution Order

Run the pipeline in the following order:

1. `smoke_test.py`
2. `iceberg_smoke_test.py`
3. `bronze_ingestion.py`
4. `data_profiling.py`
5. `data_quality.py`
6. `gold_dim_date.py`
7. `gold_dim_driver.py`
8. `gold_dim_location.py`
9. `gold_dim_weather.py`
10. `gold_dim_traffic.py`
11. `gold_dim_payment.py`
12. `gold_dim_route.py`
13. `gold_fact_uber_rides.py`
14. `gold_validation.py`
15. Driver Performance analytics
16. Route Analytics
17. Daily Analytics

Gold validation should pass before executing the analytical queries.

### Iceberg Catalog Configuration

The PySpark scripts register AWS Glue as an Iceberg catalog:

```python
.config(
    "spark.sql.catalog.AWSDataCatalog",
    "org.apache.iceberg.spark.SparkCatalog"
)
.config(
    "spark.sql.catalog.AWSDataCatalog.catalog-impl",
    "org.apache.iceberg.aws.glue.GlueCatalog"
)
.config(
    "spark.sql.catalog.AWSDataCatalog.io-impl",
    "org.apache.iceberg.aws.s3.S3FileIO"
)
.config(
    "spark.sql.catalog.AWSDataCatalog.warehouse",
    "s3://uber-lakehouse-processed/warehouse/"
)
```

The Iceberg Spark runtime JAR used by EMR is:

`/usr/share/aws/iceberg/lib/iceberg-spark4-runtime.jar`

## Key Design Decisions

### Preserve Original Records in Bronze

Bronze is an immutable representation of the ingested source data for this initial batch.

Validation and filtering happen downstream.

### Separate Data Quality from Transformation

Data Quality is an independent stage that produces metrics and rejection information before Silver is created.

### Retain Potential Duplicates

Without a reliable business key, potentially duplicated records are flagged rather than automatically removed.

### Use a Star Schema

The Gold model separates descriptive attributes into dimensions and numerical measures into the fact table.

### Preserve Data Lineage

Source file, batch ID, ingestion timestamp, and record hash are retained in the fact table.

### Validate Before Analytics

The independent Gold validation job checks table structure, keys, relationships, measures, and business rules before analytical consumption.

## Known Limitations

### Synthetic Dataset

The dataset is artificial and does not represent reliable real-world Uber operations.

### No Reliable Ride Identifier

The source data does not contain a unique ride identifier.

The record hash is useful for record-level comparison and traceability, but it is not a genuine business key.

### Artificial Date Differences

The third file differs from the other files only in the year of the Date column.

The two resulting dates contain identical analytical metrics:

| Date | Total rides | Total revenue |
|---|---:|---:|
| 2025-12-06 | 997 | 48,695.65 |
| 2026-12-06 | 997 | 48,695.65 |

Therefore, the dataset is unsuitable for meaningful year-over-year business performance analysis.

### Date and Time Inconsistency

The source Date column does not have a reliable relationship with the start and end time fields.

The project does not use those fields to derive event-time behavior.

### Surrogate Key Persistence

Dimension keys are generated during the initial Gold build.

Persistent key management would be required before supporting reliable incremental loads.

### Batch Processing

This implementation focuses on batch processing.

Incremental updates, late-arriving records, and production-grade business-key-based MERGE operations are outside the scope of this dataset.

## Future Improvements

Potential improvements for future projects:

- Use a realistic dataset with a unique ride identifier.
- Introduce reliable event timestamps.
- Implement incremental ingestion and batch tracking.
- Add persistent surrogate key management.
- Support late-arriving records.
- Implement business-key-based Iceberg MERGE operations.
- Add orchestration and automated pipeline scheduling.
- Integrate analytical outputs with a BI platform.
- Expand automated testing and monitoring.

## Project Status

**Completed: Serverless Batch Lakehouse Pipeline**

The project successfully demonstrates:

- Serverless Spark processing with EMR Serverless.
- Apache Iceberg table management.
- AWS Glue Data Catalog integration.
- Medallion Architecture.
- Data profiling and quality validation.
- Invalid record quarantine.
- Dimensional modeling with a star schema.
- Comprehensive Gold validation.
- Analytical processing using SQL and PySpark.

The pipeline is designed as a completed batch data engineering project. More advanced incremental and streaming capabilities are reserved for future projects using more realistic datasets.