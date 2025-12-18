import os
import boto3
import csv
import io
from shared.logger import logger
from shared.tracing import with_tracing

s3 = boto3.client("s3")
dynamodb = boto3.resource("dynamodb")


@with_tracing
def handler(event, context):
    correlation_id = event.get("correlation_id")
    logger.set_correlation_id(correlation_id)

    processed_bucket = event["clean_result"]["Payload"]["bucket"]
    processed_key = event["clean_result"]["Payload"]["key"]
    lookup_table_name = event.get("lookup_table")

    logger.info("Starting enrichment", bucket=processed_bucket, key=processed_key)

    obj = s3.get_object(Bucket=processed_bucket, Key=processed_key)
    csv_text = obj["Body"].read().decode("utf-8")
    reader = csv.DictReader(io.StringIO(csv_text))
    rows = list(reader)

    if not rows:
        return {
            "status": "NO_DATA",
            "bucket": processed_bucket,
            "key": processed_key
        }

    table = dynamodb.Table(lookup_table_name)

    enrichment_cols = ["customer_name", "region", "segment"]
    input_headers = reader.fieldnames
    out_headers = input_headers + enrichment_cols

    enriched_output = io.StringIO()
    writer = csv.DictWriter(enriched_output, fieldnames=out_headers)
    writer.writeheader()

    missing_keys = set()

    for row in rows:
        cust_id = row.get("customer_id")

        if not cust_id:
            missing_keys.add("customer_id")
            continue

        resp = table.get_item(Key={"customer_id": str(cust_id)})
        item = resp.get("Item")

        if not item:
            missing_keys.add(str(cust_id))
            continue

        for col in enrichment_cols:
            row[col] = item.get(col, "")

        writer.writerow(row)

    # ❌ FAIL IF LOOKUP IS EMPTY OR PARTIAL
    if missing_keys:
        logger.error("Lookup missing keys", missing_keys=list(missing_keys))
        return {
            "status": "LOOKUP_MISSING",
            "missing_keys": list(missing_keys),
            "bucket": processed_bucket,
            "key": processed_key,
            "correlation_id": correlation_id
        }

    enriched_key = f"processed/enriched/{os.path.basename(processed_key)}"

    s3.put_object(
        Bucket=processed_bucket,
        Key=enriched_key,
        Body=enriched_output.getvalue().encode("utf-8")
    )

    return {
        "status": "ENRICHED",
        "bucket": processed_bucket,
        "key": enriched_key,
        "rows": len(rows),
        "correlation_id": correlation_id
    }
