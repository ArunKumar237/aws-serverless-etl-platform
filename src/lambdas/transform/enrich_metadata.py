import os
import boto3
import csv
import io
from shared.logger import logger
from shared.tracing import with_tracing
from shared.utils import generate_correlation_id
from shared.log_utils import extract_context

s3 = boto3.client("s3")
dynamodb = boto3.resource("dynamodb")


@with_tracing
def handler(event, context):
    # ---------- Context ----------
    ctx = extract_context(event)

    correlation_id = ctx.get("correlation_id") or generate_correlation_id()
    ctx["correlation_id"] = correlation_id
    logger.set_correlation_id(correlation_id)

    processed_bucket = event["clean_result"]["bucket"]
    processed_key = event["clean_result"]["key"]
    lookup_table_name = event.get("lookup_table")

    ctx.update({
        "processed_bucket": processed_bucket,
        "processed_key": processed_key,
        "lookup_table": lookup_table_name
    })

    logger.info(
        "EnrichMetadata started",
        **ctx
    )

    try:
        # ---------- Read cleaned CSV ----------
        obj = s3.get_object(Bucket=processed_bucket, Key=processed_key)
        csv_text = obj["Body"].read().decode("utf-8")
        reader = csv.DictReader(io.StringIO(csv_text))
        rows = list(reader)

        if not rows:
            logger.info(
                "No rows found for enrichment",
                **ctx,
                status="NO_DATA"
            )
            return {
                "status": "NO_DATA",
                "bucket": processed_bucket,
                "key": processed_key,
                "correlation_id": correlation_id
            }

        table = dynamodb.Table(lookup_table_name)

        enrichment_cols = ["customer_name", "region", "segment"]
        input_headers = reader.fieldnames
        out_headers = input_headers + [c for c in enrichment_cols if c not in input_headers]

        enriched_output = io.StringIO()
        writer = csv.DictWriter(enriched_output, fieldnames=out_headers)
        writer.writeheader()

        missing_keys = set()
        enriched_rows = 0

        # ---------- Enrichment ----------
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
            enriched_rows += 1

        # ---------- FAIL if lookup incomplete ----------
        if missing_keys:
            logger.error(
                "Lookup enrichment failed",
                **ctx,
                missing_keys=list(missing_keys),
                status="LOOKUP_MISSING"
            )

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

        logger.info(
            "EnrichMetadata completed",
            **ctx,
            enriched_key=enriched_key,
            rows=enriched_rows,
            status="SUCCESS"
        )

        return {
            "status": "ENRICHED",
            "bucket": processed_bucket,
            "key": enriched_key,
            "rows": enriched_rows,
            "correlation_id": correlation_id
        }

    except Exception as e:
        logger.error(
            "EnrichMetadata failed",
            **ctx,
            error=str(e)
        )
        raise
