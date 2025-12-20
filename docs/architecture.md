# Architecture Overview

This project implements a serverless ETL (Extract, Transform, Load) pipeline on AWS using event-driven and managed services.

The system processes CSV files uploaded to Amazon S3, validates and cleans the data, enriches it using DynamoDB lookup data, converts it to XML, and tracks processing metadata.

---

## High-Level Architecture

- Amazon S3 is used for raw, processed, and curated data storage
- AWS Step Functions orchestrate the ETL workflow
- AWS Lambda functions perform validation, cleaning, enrichment, and conversion
- Amazon DynamoDB stores lookup data and file processing metadata
- Amazon EventBridge triggers the pipeline on CSV uploads
- AWS KMS encrypts all data at rest
- Amazon SNS and SQS are provisioned for future extensions

---

## Data Flow

1. A CSV file is uploaded to the raw S3 bucket under the `raw/` prefix
2. EventBridge captures the S3 Object Created event
3. EventBridge triggers the Step Functions state machine
4. The state machine checks file metadata in DynamoDB
5. If not already processed, metadata is created with status `IN_PROGRESS`
6. Lambda functions execute sequentially:
   - Validate raw CSV
   - Clean and normalize CSV
   - Enrich data using lookup table
   - Convert enriched CSV to XML
7. On success, metadata status is updated to `COMPLETED`
8. On failure, metadata status is updated to `FAILED` with a reason

---

## Buckets

- Raw bucket  
  Stores uploaded CSV files  
  Example: `etl-dev-raw-dev/raw/sample.csv`

- Processed bucket  
  Stores cleaned and enriched CSV files  
  Example:
  - `processed/cleaned/sample.csv`
  - `processed/enriched/sample.csv`

- Curated bucket  
  Stores final XML output  
  Example: `curated/sample.xml`

---

## DynamoDB Tables

- Lookup table  
  Stores reference data used for enrichment

- File metadata table  
  Tracks processing status, execution ID, timestamps, and failure reasons

---

## Security

- All S3 buckets and DynamoDB tables use KMS encryption
- IAM roles follow least-privilege access
- Step Functions control execution flow and retries

---

## Design Notes

- The pipeline is synchronous using Step Functions
- SNS, SQS, and DLQ are provisioned but not actively used at runtime
- The design supports future async processing and alerting extensions
