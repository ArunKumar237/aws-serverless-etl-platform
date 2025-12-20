# Step Functions Workflow

This document describes the AWS Step Functions state machine used to orchestrate the ETL pipeline.

---

## State Machine Purpose

The state machine coordinates all processing steps, handles retries, tracks metadata, and ensures idempotency for file processing.

---

## State Flow

1. CheckFileMetadata  
    Reads the file metadata table to determine if the file was already processed

2. AlreadyProcessed (Choice)  
    - If status is `COMPLETED`, execution ends successfully
    - Otherwise, processing continues

3. CreateFileMetadata  
    Creates a metadata entry with status `IN_PROGRESS`  
    Uses a conditional write to avoid duplicates

4. ValidateRawCSV  
    Validates CSV structure and required headers

5. CleanData  
    Normalizes headers, removes empty rows, and stores cleaned CSV

6. EnrichMetadata  
    Enriches rows using DynamoDB lookup data  
    Fails if lookup data is missing

7. CheckEnrichmentResult (Choice)  
    - If lookup data is missing, mark metadata as `FAILED`
    - Otherwise, continue

8. ConvertToXML  
    Converts enriched CSV to XML and stores in curated bucket

9. MarkSuccess  
    Updates metadata status to `COMPLETED`

---

## Failure Handling

- Lambda tasks retry with exponential backoff
- Any task failure updates metadata with status `FAILED`
- Failure reason and missing keys are stored in DynamoDB
- Execution stops immediately on critical failure

---

## Idempotency

- File ID is derived from `bucket:key`
- Conditional DynamoDB writes prevent duplicate processing
- Re-uploaded files are safely ignored if already completed

---

## Input Example

```json
{
  "bucket": "etl-dev-raw-dev",
  "key": "raw/sample.csv",
  "processed_bucket": "etl-dev-processed-dev",
  "curated_bucket": "etl-dev-curated-dev",
  "lookup_table": "etl-dev-lookup",
  "correlation_id": "uuid"
}
```

## Output

Successful execution ends with metadata status `COMPLETED`.

Failed execution ends with metadata status `FAILED`.

---
