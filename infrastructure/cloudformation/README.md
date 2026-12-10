# AWS Infrastructure Documentation

## Overview

This directory contains the AWS CloudFormation template generated using the AWS CloudFormation IaC Generator.

The template documents the existing AWS infrastructure supporting the Uber Lakehouse Batch Data Pipeline.

The infrastructure was initially provisioned through the AWS Management Console. CloudFormation IaC Generator was used to scan the existing resources and generate a template representing their configurations.

**Purpose:** Infrastructure documentation and configuration reference.

## AWS Environment

| Property | Value |
|---|---|
| Cloud provider | Amazon Web Services |
| Region | US East (Ohio) |
| Region identifier | `us-east-2` |
| Infrastructure documentation | AWS CloudFormation |
| Infrastructure discovery | CloudFormation IaC Generator |
| Application workload | Apache Spark |
| Processing service | Amazon EMR Serverless |
| Data catalog | AWS Glue |
| Storage | Amazon S3 |
| Table format | Apache Iceberg |

## Repository Structure

```text
infrastructure/
└── cloudformation/
    ├── lakehouse-infrastructure.yaml
    └── README.md
```

### Files

| File | Description |
|---|---|
| `lakehouse-infrastructure.yaml` | Generated CloudFormation template describing the existing AWS resources. |
| `README.md` | Documentation of the infrastructure and its configurations. |

## Infrastructure Resources

The generated CloudFormation template contains six AWS resources.

### 1. Amazon S3

Three S3 buckets provide storage for the lakehouse architecture.

| Bucket | Purpose |
|---|---|
| `uber-lakehouse-raw` | Stores the original Uber rides CSV files. |
| `uber-lakehouse-processed` | Stores processed data, Iceberg tables, data quality results, and validation reports. |
| `uber-lakehouse-code` | Stores Spark application scripts. |

#### Bucket configurations

The generated template identifies the following configurations:

- Public access blocked.
- Bucket owner enforced object ownership.
- AES256 server-side encryption.
- Retention policies configured to retain buckets when the CloudFormation resource is deleted or replaced.

The `uber-lakehouse-code` bucket has versioning enabled in the generated template.

Versioning is not specified for the other two buckets in the generated template.

### 2. AWS Glue Data Catalog

**Resource:** `AWS::Glue::Database`

| Property | Value |
|---|---|
| Database name | `uber_database` |
| Purpose | Central metadata catalog for the lakehouse |
| Catalog | AWS Glue Data Catalog |

The Glue Data Catalog stores metadata describing the Apache Iceberg tables used by the Bronze, Silver, and Gold layers.

It allows Spark workloads to discover and query registered tables.

The database has a retention policy configured in the generated template.

### 3. AWS IAM

**Resource:** `AWS::IAM::Role`

| Property | Value |
|---|---|
| Role name | `UberLakehouseEMRExecutionRole` |
| Purpose | Execution permissions for EMR Serverless |
| Trusted service | `emr-serverless.amazonaws.com` |

The execution role allows EMR Serverless workloads to access the resources required by the data pipeline.

The generated inline policy includes the following permissions:

**Amazon S3**
- Read raw source data.
- Read Spark application scripts.
- Read, write, and delete processed data.
- List the required buckets.
- Retrieve bucket locations.

**AWS Glue**
- Read database and table metadata.
- Create and update tables.
- Delete tables.
- Read and manage partitions.

The Glue permissions in the generated template use a wildcard resource scope.

This configuration is documented as discovered and has not been modified as part of this documentation exercise.

### 4. Amazon EMR Serverless

**Resource:** `AWS::EMRServerless::Application`

| Property | Value |
|---|---|
| Application name | `uber-lakehouse-app` |
| Application type | Spark |
| EMR release | `emr-spark-8.0.0` |
| Architecture | X86_64 |
| Maximum CPU capacity | 6 vCPU |
| Maximum memory capacity | 32 GB |
| Maximum disk capacity | 40 GB |
| Auto-start | Enabled |
| Auto-stop | Enabled |
| Idle timeout | 15 minutes |
| Managed persistence | Enabled |

EMR Serverless provides the execution environment for the Apache Spark applications.

The application runs the different stages of the lakehouse pipeline, including:

1. Bronze ingestion.
2. Data profiling and quality validation.
3. Silver transformations.
4. Gold dimension and fact table creation.
5. Gold data validation.
6. Analytical queries.

The generated template also captures the Spark configuration that integrates the application with the AWS Glue Data Catalog.

## Infrastructure Architecture

The following diagram illustrates the relationship between the infrastructure resources.

```mermaid
flowchart TB
    RAW["Amazon S3<br/>uber-lakehouse-raw"]
    CODE["Amazon S3<br/>uber-lakehouse-code"]
    PROCESSED["Amazon S3<br/>uber-lakehouse-processed"]

    IAM["AWS IAM<br/>UberLakehouseEMRExecutionRole"]

    EMR["Amazon EMR Serverless<br/>Spark 4.0.2"]

    GLUE["AWS Glue Data Catalog<br/>uber_database"]

    RAW -->|"Read source data"| EMR
    CODE -->|"Load Spark scripts"| EMR
    IAM -->|"Execution permissions"| EMR

    EMR -->|"Read and write data"| PROCESSED
    EMR <-->|"Read and update metadata"| GLUE
```

## CloudFormation Template Generation

The infrastructure template was generated using AWS CloudFormation IaC Generator.

The process consisted of:

1. Scanning the AWS account resources in `us-east-2`.
2. Reviewing the discovered resources.
3. Selecting the six resources associated with the lakehouse.
4. Generating a CloudFormation template.
5. Downloading the generated YAML file.
6. Adding the template to the GitHub repository.

The original resources were created manually through the AWS Management Console.

CloudFormation IaC Generator was used to document their existing configurations.

### Resource coverage

The generated template documents the six selected AWS resources.

It does not represent every component of the lakehouse implementation.

For example, the template does not document:

- S3 object contents.
- Individual Iceberg table schemas and snapshots.
- Spark application source code.
- Historical EMR job executions.
- Data quality results.
- Analytical query results.

These components are documented separately through the project source code and main README.

## References

- [AWS CloudFormation IaC Generator](https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/generate-IaC.html)
- [AWS CloudFormation User Guide](https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/Welcome.html)
- [Amazon EMR Serverless](https://docs.aws.amazon.com/emr/latest/EMR-Serverless-UserGuide/what-is.html)
- [AWS Glue Data Catalog](https://docs.aws.amazon.com/glue/latest/dg/catalog-and-crawler.html)