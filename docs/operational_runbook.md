```markdown
# Operational Runbook

This document describes how to operate, monitor, and troubleshoot the ETL pipeline in production.

---

## How to Trigger the Pipeline

- Upload a CSV file to the raw S3 bucket
- The file must be under the `raw/` prefix
- The file must have a `.csv` extension

Example: `etl-dev-raw-dev/raw/sample.csv`

---

## Required CSV Format

The raw CSV must contain the following headers:

- customer_id
- policy_id
- amount

Example:
```csv
customer_id,policy_id,amount
101,P100,500
202,P200,800
303,P300,600
```

---

## Lookup Table Example

The DynamoDB lookup table must contain matching customer_id entries.

Example item:

```json
{
    "customer_id": "101",
    "customer_name": "Alice",
    "region": "APAC",
    "segment": "Retail"
}
```

If any customer_id is missing, the pipeline fails.

---

## Monitoring

- AWS Step Functions console shows execution history
- CloudWatch Logs capture Lambda logs with correlation IDs
- DynamoDB metadata table shows file status

Metadata statuses:
- IN_PROGRESS
- COMPLETED
- FAILED

---

## Failure Scenarios

- Missing CSV headers
- Invalid CSV format
- Missing lookup table entries
- Lambda runtime errors

On failure:
- Processing stops immediately
- Metadata is updated with failure reason
- No partial outputs are promoted

---

## Reprocessing Files

1. Delete the file entry from the metadata table
2. Re-upload the CSV file
3. The pipeline will reprocess the file

---

## Cleanup

To delete all resources:

```bash
cdk destroy --all
```

---

## Notes

- SNS topic is provisioned but no subscriptions are enabled
- SQS and DLQ are provisioned for future asynchronous extensions
- The current implementation uses Step Functions for orchestration
```
