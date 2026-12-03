# Uber Rides Lakehouse Pipeline

A serverless data engineering project built with **AWS EMR Serverless, Apache Spark, Apache Iceberg, Amazon S3, and AWS Glue**.

The project implements a batch data lakehouse architecture using Uber rides datasets. It demonstrates data ingestion, data quality validation, duplicate detection, data transformation, and dimensional modeling.

The goal is to build a reliable and maintainable analytical data pipeline following modern data engineering practices.

---

## Table of Contents

- [Project Overview](#project-overview)
- [Architecture](#architecture)
- [Technology Stack](#technology-stack)
- [Dataset](#dataset)
- [Data Lakehouse Design](#data-lakehouse-design)
  - [Bronze Layer](#1-bronze-layer)
  - [Data Quality Layer](#2-data-quality-layer)
  - [Silver Layer](#3-silver-layer)
  - [Gold Layer](#4-gold-layer)
- [Data Quality Strategy](#data-quality-strategy)
- [Project Structure](#project-structure)
- [AWS Infrastructure](#aws-infrastructure)
- [Execution Workflow](#execution-workflow)
- [Current Implementation Status](#current-implementation-status)
- [Design Decisions](#design-decisions)
- [Known Limitations](#known-limitations)
- [Future Improvements](#future-improvements)

---

## Project Overview

This project recreates and extends a serverless lakehouse batch processing architecture on AWS.

The pipeline processes raw Uber rides data and transforms it into structured, analytics-ready datasets.

The architecture follows the Medallion Architecture:

- **Bronze:** Stores the original source records with ingestion metadata.
- **Silver:** Contains validated, typed, and deduplicated records.
- **Gold:** Provides dimensional models optimized for analytical queries.

Apache Iceberg is used as the table format, providing features such as ACID transactions, schema evolution, and table snapshots.

AWS Glue Data Catalog manages the table metadata, while Amazon S3 stores the underlying data.

### Main objectives

- Build a serverless batch data pipeline.
- Preserve original source data.
- Implement data quality validation and quarantine.
- Detect exact and potential duplicates.
- Use Apache Iceberg for reliable table management.
- Implement dimensional modeling using a star schema.
- Prepare analytical datasets for reporting and business intelligence.

---

## Architecture

```text
                   SOURCE DATA
                       |
                       v
                  Amazon S3
                   RAW LAYER
                       |
                       v
              AWS EMR Serverless
                 Apache Spark
                       |
                       v
                BRONZE LAYER
              Iceberg Table
                       |
                       v
              DATA QUALITY STEP
              /              \
             /                \
            v                  v
       SILVER LAYER       QUARANTINE
       Valid Records      Invalid Records
            |
            v
       GOLD LAYER
       Star Schema
            |
            v
     Analytical Queries
       (Athena / Spark)
```

### AWS components

| Component | Responsibility |
|---|---|
| Amazon S3 | Stores raw data, scripts, and processed data. |
| AWS EMR Serverless | Executes Apache Spark jobs without managing clusters. |
| Apache Spark | Performs ingestion, transformation, validation, and aggregation. |
| Apache Iceberg | Provides transactional table management. |
| AWS Glue Data Catalog | Stores table metadata and catalog information. |
| Amazon Athena | Can be used for SQL-based analytical queries. |

---

## Technology Stack

| Technology | Purpose |
|---|---|
| AWS S3 | Object storage |
| AWS EMR Serverless | Serverless Spark execution |
| Apache Spark 4.0.2 | Distributed data processing |
| Apache Iceberg 1.10.1 | Lakehouse table format |
| AWS Glue Data Catalog | Metadata management |
| Python | Pipeline implementation |
| SQL | Data validation and analytical queries |

**Execution environment:**

- AWS Region: `us-east-2`
- EMR Release: `8.0`
- Spark Runtime: `4.0.2-amzn-0`

---

## Dataset

The project uses three CSV files containing synthetic Uber rides data.

```text
data-1.csv
data-2.csv
data-3.csv
```

Each file contains 1,000 records.

**Total source records: 3,000.**

### Source schema

| Column | Description |
|---|---|
| Date | Ride date |
| driver_number | Driver identifier |
| start_point | Starting location |
| end_point | Destination |
| distance_travelled | Distance travelled in kilometres |
| speed | Average speed in kilometres per hour |
| start_time | Ride starting time |
| end_time | Ride ending time |
| driver_rating | Driver rating |
| fare_amount | Ride fare |
| weather_conditions | Weather conditions |
| traffic_conditions | Traffic conditions |
| payment_method | Payment method |
| passenger_count | Number of passengers |
| duration | Ride duration in seconds |
| route_taken | Route information |

### Dataset observations

During data profiling, the following characteristics were identified:

- The third dataset differs from the first two mainly by the year in the `Date` column.
- The datasets contain repeated underlying records.
- The `Date` column uses the `dd/MM/yyyy` format.
- `duration` is measured in seconds.
- `distance_travelled` is measured in kilometres.
- `speed` is measured in kilometres per hour.
- The relationship between `Date`, `start_time`, and `end_time` is not reliable.

Because the dataset is synthetic, its temporal relationships should not be interpreted as realistic ride-event timestamps.

---

## Data Lakehouse Design

The pipeline follows a layered architecture.

### 1. Bronze Layer

**Table:** `uber_catalog.uber_database.bronze_uber_rides`

The Bronze layer stores the original source records.

Its primary responsibility is data preservation.

Characteristics:

- Preserves all source records, including invalid records.
- Keeps the original source columns as strings.
- Does not deduplicate records.
- Adds ingestion metadata.
- Retains information about the source file and ingestion batch.

Additional columns:

| Column | Description |
|---|---|
| `_corrupt_record` | Captures malformed CSV records when detected. |
| `_source_file` | Original source file. |
| `_ingestion_timestamp` | Timestamp when the record was ingested. |
| `_batch_id` | Identifier of the ingestion batch. |

**Initial ingestion results:**

| Metric | Result |
|---|---:|
| Source files | 3 |
| Records ingested | 3,000 |
| Records in Bronze | 3,000 |

Bronze is designed to be an immutable historical record of ingestion rather than a cleaned dataset.

### 2. Data Quality Layer

The data quality process runs between Bronze and Silver.

It is responsible for profiling, validation, duplicate detection, and classification of records.

Main operations:

- Parse and validate data types.
- Identify missing values.
- Detect invalid numeric values.
- Validate business rules.
- Calculate record fingerprints.
- Identify exact duplicates.
- Identify potential duplicates.
- Separate valid and invalid records.
- Generate data quality metrics.

Two hashes are generated:

**`record_hash`**

A SHA-256 fingerprint generated from all 16 original source columns.

It identifies records with identical source values.

**`ride_pattern_hash`**

A SHA-256 fingerprint generated from the original columns, excluding `Date`.

It identifies records with matching ride attributes but potentially different dates.

These fingerprints support duplicate analysis. They are not genuine source business identifiers.

### 3. Silver Layer

**Table:** `uber_catalog.uber_database.silver_uber_rides`

The Silver layer contains validated and typed records.

Characteristics:

- Invalid records are excluded.
- Numeric columns are converted to appropriate data types.
- The `Date` column is parsed using `dd/MM/yyyy`.
- Exact duplicate records are removed.
- Potential duplicates are retained and flagged.
- Data quality metadata is preserved.

Potential duplicate records are not automatically removed because their matching attributes do not prove that they represent the same real-world ride.

### Quarantine

Invalid records are stored separately for inspection and future remediation.

**Table:** `uber_catalog.uber_database.quarantine_uber_rides`

Each quarantined record includes rejection information, allowing invalid records to be investigated without losing the original source data.

### 4. Gold Layer

The Gold layer provides analytical datasets using a **star schema**.

The selected fact table grain is:

> One row represents one valid, exact-deduplicated ride record from Silver.

#### Planned dimensional model

```text
                    gold_dim_date
                         |
                         |
gold_dim_driver ---------|
                         |
gold_dim_location -------|
                         |
gold_dim_weather --------|
                         |
gold_dim_traffic --------|---- gold_fact_uber_rides
                         |
gold_dim_payment --------|
                         |
gold_dim_route ----------|
```

#### Fact table

`gold_fact_uber_rides`

Planned measures:

- Distance travelled
- Speed
- Duration
- Fare amount
- Driver rating
- Passenger count

Planned foreign keys:

- `date_key`
- `driver_key`
- `start_location_key`
- `end_location_key`
- `weather_key`
- `traffic_key`
- `payment_key`
- `route_key`

The `record_hash` will be retained as a record identifier and lineage reference.

It is not a guaranteed business key.

#### Dimensions

| Dimension | Table | Description |
|---|---|---|
| Date | `gold_dim_date` | Calendar attributes. |
| Driver | `gold_dim_driver` | Driver information. |
| Location | `gold_dim_location` | Unique starting and ending locations. |
| Weather | `gold_dim_weather` | Weather conditions. |
| Traffic | `gold_dim_traffic` | Traffic conditions. |
| Payment | `gold_dim_payment` | Payment methods. |
| Route | `gold_dim_route` | Route information. |

The location dimension is a **role-playing dimension**.

The same dimension is referenced twice by the fact table:

- `start_location_key`
- `end_location_key`

This avoids maintaining two separate location dimensions.

---

## Data Quality Strategy

Data quality validation is performed before records enter Silver.

### Validation rules

| Column | Validation |
|---|---|
| Date | Must be parseable using `dd/MM/yyyy`. |
| driver_number | Must not be null and must be numeric. |
| start_point | Must not be null. |
| end_point | Must not be null. |
| distance_travelled | Must be numeric and greater than zero. |
| speed | Must be numeric and greater than zero. |
| driver_rating | Must be between 1 and 5. |
| fare_amount | Must be numeric and greater than or equal to zero. |
| passenger_count | Must be greater than zero. |
| duration | Must be greater than zero. |

### Initial data quality results

The validated data quality process produced the following results:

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
| Quarantined records | 9 |

All nine invalid records were rejected because their duration was zero.

Exact duplicates were removed from Silver, while potential duplicates were retained.

### Data quality metrics

Metrics are persisted in:

`uber_catalog.uber_database.data_quality_metrics`

JSON metrics are also written to:

`s3://uber-lakehouse-processed/data-quality/metrics/`

Additional profiling outputs:

```text
s3://uber-lakehouse-processed/data-quality/
    |
    +-- profiling/
    |
    +-- duplicate-groups/
    |
    +-- metrics/
```

---

## Project Structure

The project scripts are organized by pipeline stage.

```text
uber-lakehouse/
|
+-- README.md
|
+-- scripts/
|   |
|   +-- bronze_ingestion.py
|   |
|   +-- data_profiling.py
|   |
|   +-- data_quality.py
|   |
|   +-- gold_dim_date.py
|   |
|   +-- gold_dim_driver.py
|   |
|   +-- gold_dim_location.py
|   |
|   +-- gold_dim_weather.py
|   |
|   +-- gold_dim_traffic.py
|   |
|   +-- gold_dim_payment.py
|   |
|   +-- gold_dim_route.py
|   |
|   +-- gold_fact_uber_rides.py
|
+-- data/
    |
    +-- data-1.csv
    +-- data-2.csv
    +-- data-3.csv
```

*Note: The Gold scripts listed after `gold_dim_location.py` represent planned components, not completed implementations.*

---

## AWS Infrastructure

### S3 buckets

| Bucket | Responsibility |
|---|---|
| `uber-lakehouse-raw` | Original source datasets. |
| `uber-lakehouse-code` | Spark application scripts. |
| `uber-lakehouse-processed` | Iceberg warehouse, quality outputs, and processed data. |

### Important S3 paths

```text
uber-lakehouse-raw/
    |
    +-- data/
        |
        +-- data-1.csv
        +-- data-2.csv
        +-- data-3.csv


uber-lakehouse-code/
    |
    +-- scripts/


uber-lakehouse-processed/
    |
    +-- warehouse/
    |
    +-- validation/
    |
    +-- data-quality/
        |
        +-- profiling/
        +-- duplicate-groups/
        +-- metrics/
```

### Glue Data Catalog

Database:

`uber_database`

Catalog:

`uber_catalog`

Iceberg warehouse:

`s3://uber-lakehouse-processed/warehouse/`

### IAM

The EMR Serverless execution role is:

`UberLakehouseEMRExecutionRole`

It requires the appropriate permissions to access the S3 buckets and read and write Glue Data Catalog metadata.

---

## Execution Workflow

The pipeline is executed using Spark applications on EMR Serverless.

Current execution order:

1. `bronze_ingestion.py`
2. `data_profiling.py`
3. `data_quality.py`
4. `gold_dim_date.py`
5. `gold_dim_driver.py`
6. `gold_dim_location.py`

The remaining Gold dimensions and fact table will be implemented next.

### Spark and Iceberg configuration

The Spark application uses Apache Iceberg with the AWS Glue Catalog.

Main Spark configuration:

```python
.config(
    "spark.sql.extensions",
    "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
)
.config(
    "spark.sql.catalog.uber_catalog",
    "org.apache.iceberg.spark.SparkCatalog"
)
.config(
    "spark.sql.catalog.uber_catalog.catalog-impl",
    "org.apache.iceberg.aws.glue.GlueCatalog"
)
.config(
    "spark.sql.catalog.uber_catalog.warehouse",
    "s3://uber-lakehouse-processed/warehouse/"
)
.config(
    "spark.sql.catalog.uber_catalog.io-impl",
    "org.apache.iceberg.aws.s3.S3FileIO"
)
```

Iceberg runtime JAR:

```text
/usr/share/aws/iceberg/lib/iceberg-spark4-runtime.jar
```

---

## Current Implementation Status

| Component | Status |
|---|---|
| AWS infrastructure | Completed |
| EMR Serverless application | Completed |
| Spark and Iceberg configuration | Completed |
| S3 smoke test | Completed |
| Iceberg smoke test | Completed |
| Bronze ingestion | Completed |
| Data profiling | Completed |
| Data quality validation | Completed |
| Silver layer | Completed |
| Quarantine layer | Completed |
| Data quality metrics | Completed |
| Gold date dimension | Completed |
| Gold driver dimension | Completed |
| Gold location dimension | Completed |
| Gold weather dimension | Planned |
| Gold traffic dimension | Planned |
| Gold payment dimension | Planned |
| Gold route dimension | Planned |
| Gold fact table | Planned |
| Star schema validation | Planned |
| Analytical queries | Planned |

---

## Design Decisions

### Preserve original Bronze records

Bronze does not remove invalid records or duplicates.

This ensures that the original ingested data remains available for auditing and reprocessing.

### Separate data quality from transformation

Data quality is an independent processing step between Bronze and Silver.

This makes validation rules and quality metrics easier to maintain and inspect.

### Distinguish exact and potential duplicates

Exact duplicates are identified using `record_hash`.

Potential duplicates are identified using `ride_pattern_hash`, which excludes the date.

Potential duplicates are retained because matching attributes alone do not establish that two records represent the same ride.

### Avoid inventing business identifiers

The original dataset does not provide a reliable unique ride identifier.

The pipeline therefore uses a record fingerprint for lineage and record identification rather than pretending that an artificial identifier represents a real business key.

### Use a star schema

Gold is designed around a central fact table and reusable dimensions.

The model supports different analytical perspectives, including:

- Driver performance.
- Route analytics.
- Daily ride analytics.

### Use Apache Iceberg

Iceberg provides transactional table operations and supports future implementation of incremental processing.

The project has already tested Iceberg `MERGE INTO` functionality.

The use of `MERGE INTO` in production pipeline processing will be developed when reliable source identity and update semantics are available.

---

## Known Limitations

The source dataset has several limitations that affect analytical interpretation.

1. It does not contain a genuine unique ride identifier.
2. The date and time fields do not have a reliable temporal relationship.
3. Potential duplicates may represent either repeated rides or artificial copies.
4. The date dimension currently contains only two dates.
5. The current surrogate keys are generated from sorted natural values. Incremental processing will require persistent key mappings to prevent existing keys from changing.
6. The dataset is synthetic and should not be treated as a realistic representation of actual Uber operations.

These limitations are documented rather than hidden through artificial assumptions.

---

## Future Improvements

The following improvements are planned:

- Complete all Gold dimensions.
- Implement and validate the Gold fact table.
- Validate foreign-key relationships and referential integrity.
- Implement analytical SQL queries for driver, route, and daily performance.
- Introduce persistent surrogate-key management.
- Implement incremental ingestion and batch tracking.
- Introduce Iceberg `MERGE INTO` for reliable updates and late-arriving records.
- Improve the source dataset with realistic timestamps and a genuine ride identifier.
- Add automated pipeline orchestration.
- Implement monitoring, logging, and failure handling.
- Improve data quality reporting and historical metrics tracking.

---

## Project Goal

The final objective is to deliver a complete, reproducible, and maintainable AWS Serverless Lakehouse pipeline.

The project emphasizes data preservation, data quality, transactional table management, dimensional modeling, and reliable data processing.