# AWS Serverless ETL Platform

A production-style **event-driven serverless ETL pipeline** built using **AWS CDK (Python)**.  
This project demonstrates how large-scale data ingestion and transformation systems are designed using **AWS-native services**, with strong emphasis on **idempotency, orchestration, failure handling, and observability**.

This project is suitable for **backend / cloud / data engineering interviews** and reflects **freelance-style real-world work done before Deloitte**.

---

## Architecture Overview

```
S3 (raw/*.csv)
    ↓
EventBridge Rule
    ↓
Step Functions Orchestrator
    ↓
Validate → Clean → Enrich → Convert → Store
    ↓
S3 (processed/curated)
```

**Components:**
- **Trigger:** CSV file uploaded to S3 `raw/` bucket
- **Detection:** EventBridge detects upload event
- **Orchestration:** AWS Step Functions coordinates pipeline
- **Processing:** Lambda functions handle each stage
- **Metadata:** DynamoDB tracks enrichment and status
- **Notifications:** SNS alerts on failures

---

## Technology Stack

- Python 3.11
- AWS CDK (Python)
- AWS Lambda
- AWS Step Functions
- Amazon S3
- Amazon DynamoDB
- Amazon SNS
- Amazon SQS (DLQ)
- Amazon EventBridge
- AWS CloudWatch
- AWS X-Ray

---

## S3 Buckets

- **Raw Bucket:** `etl-dev-raw-dev/raw/*.csv` (incoming CSV files)
- **Processed Bucket:** `processed/cleaned/`, `processed/enriched/` (cleaned and enriched data)
- **Curated Bucket:** Final XML output

---

## DynamoDB Tables

### 1. Lookup Table (`etl-dev-lookup`)
Stores reference data for enrichment.
- **Primary Key:** `customer_id` (string)
- **Attributes:** `customer_name`, `region`, `segment`

### 2. File Metadata Table (`etl-dev-file-metadata`)
Tracks processing status and ensures idempotency.
- **Primary Key:** `file_id` (format: `bucket:key`)
- **Attributes:** `status` (IN_PROGRESS | COMPLETED | FAILED), `execution_id`, `created_at`, `last_updated`, `reason`, `missing_keys`

---

## Lambda Functions

| Function | Purpose |
|----------|---------|
| Validate Raw CSV | Validates file type and required headers |
| Clean Data | Normalizes headers, removes empty rows |
| Enrich Metadata | Enriches rows using DynamoDB lookup |
| Convert to XML | Converts enriched CSV to XML format |

---

## Step Functions Workflow

**States:**
1. CheckFileMetadata
2. SkipAlreadyProcessed
3. CreateFileMetadata
4. ValidateRawCSV
5. CleanData
6. EnrichMetadata
7. ConvertToXML
8. MarkSuccess / MarkFailed

**Features:** Idempotency checks, conditional branching, centralized error handling, metadata updates.

---

## Failure Handling

- Lambda retries with exponential backoff
- Critical failures stop pipeline immediately
- Metadata table updated with failure reason
- SNS topic is provisioned for failure notifications and integrated with Step Functions, but email subscriptions were not enabled in this implementation.
- SQS and DLQ are provisioned for future asynchronous extensions

---

## Observability

- Structured logging with correlation IDs
- AWS X-Ray tracing enabled
- CloudWatch Logs for debugging
- CloudWatch Alarms for Lambda errors

---

## Sample CSV Input

```csv
customer_id,policy_id,amount
101,P100,500
202,P200,800
303,P300,600
```

**Upload to:** `s3://etl-dev-raw-dev/raw/sample.csv`

---

## Deployment

**Prerequisites:**
- AWS CLI configured
- AWS CDK installed
- Python 3.11

**Steps:**
```bash
cdk bootstrap
cdk deploy --all
```

---

## Project Highlights

- Event-driven architecture
- Strong idempotency guarantees
- Production-grade orchestration
- Clear separation of concerns
- Resume-safe real-world design

---

## What This Project Does NOT Use

AWS Glue, Athena, EMR, or manual servers (deliberate architectural choice).

---

## Future Enhancements

- Glue Catalog integration
- Athena analytics
- CI/CD with GitHub Actions
- Schema validation layer
- API-triggered reprocessing

---

## Author

**Arun Kumar**  
Backend & Cloud Engineer | AWS | Python | Django | Serverless

## License

MIT License
