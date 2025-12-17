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

    processed_bucket = event["clean_result"]["Payload"]["bucket"]          # processed bucket name
    processed_key = event["clean_result"]["Payload"]["key"]                 # cleaned CSV key (e.g., processed/.../file.csv)
    lookup_table_name = event.get("lookup_table")  # DynamoDB table for enrichment

    logger.info("Starting enrichment", bucket=processed_bucket, key=processed_key, table=lookup_table_name)

    try:
        # Read cleaned CSV from processed bucket
        obj = s3.get_object(Bucket=processed_bucket, Key=processed_key)
        csv_text = obj["Body"].read().decode("utf-8")
        reader = csv.DictReader(io.StringIO(csv_text))
        rows = list(reader)

        # If there are no rows, early return
        if not rows:
            logger.info("No rows to enrich", rows=0)
            return {"status": "no_data", "bucket": processed_bucket, "key": processed_key, "correlation_id": correlation_id}

        # Prepare DynamoDB table
        table = dynamodb.Table(lookup_table_name)

        # Determine enrichment columns (we will add customer_name, region, segment if available)
        enrichment_cols = set()

        enriched_output = io.StringIO()
        # We'll use existing headers and add enrichment columns dynamically
        input_headers = reader.fieldnames
        # perform a sample lookup to collect keys to add, or just define common keys
        enrichment_cols = ["customer_name", "region", "segment"]

        out_headers = input_headers + [c for c in enrichment_cols if c not in input_headers]
        writer = csv.DictWriter(enriched_output, fieldnames=out_headers)
        writer.writeheader()

        # For each row, lookup and enrich
        for row in rows:
            cust_id = row.get("customer_id") or row.get("customerid")  # tolerate header variants
            enrichment = {}

            if cust_id:
                try:
                    resp = table.get_item(Key={"customer_id": str(cust_id)})
                    item = resp.get("Item")
                    if item:
                        # Copy expected enrichment fields if present
                        for col in enrichment_cols:
                            if col in item:
                                enrichment[col] = item[col]
                    else:
                        logger.debug("Lookup miss", customer_id=cust_id)
                except Exception as e:
                    # Log but continue — enrichment failures shouldn't block entire file
                    logger.error("DynamoDB lookup failed", error=str(e), customer_id=cust_id)
            else:
                logger.debug("Row without customer_id", row=row)

            # Merge and write
            out_row = {**row}
            for k in enrichment_cols:
                out_row[k] = enrichment.get(k, "")
            writer.writerow(out_row)

        # Upload enriched CSV to processed/enriched/ prefix (or processed/enriched/<filename>)
        enriched_key = enriched_key = f"processed/enriched/{os.path.basename(processed_key)}"

        if enriched_key == processed_key:  # fallback if replace didn't change
            enriched_key = f"processed/enriched/{processed_key.split('/')[-1]}"

        s3.put_object(Bucket=processed_bucket, Key=enriched_key, Body=enriched_output.getvalue().encode("utf-8"))

        logger.info("Enrichment complete", enriched_key=enriched_key, rows=len(rows))

        return {
            "status": "enriched",
            "bucket": processed_bucket,
            "key": enriched_key,
            "correlation_id": correlation_id,
            "rows": len(rows)
        }

    except Exception as e:
        logger.error("Enrichment failed", error=str(e))
        raise
