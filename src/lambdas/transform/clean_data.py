import boto3
import csv
import io
import os
from shared.logger import logger
from shared.tracing import with_tracing
from shared.utils import generate_correlation_id
from shared.log_utils import extract_context

s3 = boto3.client("s3")


def normalize_header(header: str) -> str:
    """
    Normalize headers:
    - lowercase
    - replace spaces with underscores
    - remove special characters
    """
    import re
    header = header.strip().lower().replace(" ", "_")
    header = re.sub(r"[^a-zA-Z0-9_]", "", header)
    return header

@with_tracing
def handler(event, context):
    # ---------- Extract & Prepare Context ----------
    ctx = extract_context(event)

    correlation_id = ctx.get("correlation_id") or generate_correlation_id()
    ctx["correlation_id"] = correlation_id
    logger.set_correlation_id(correlation_id)

    source_bucket = ctx["bucket"]
    source_key = ctx["key"]
    processed_bucket = event["processed_bucket"]

    if not processed_bucket:
        raise KeyError("processed_bucket missing in event")

    logger.info("CleanData started", **ctx)

    try:
        # ---------- Read CSV from S3 ----------
        response = s3.get_object(Bucket=source_bucket, Key=source_key)
        csv_content = response["Body"].read().decode("utf-8")

        input_reader = csv.DictReader(io.StringIO(csv_content))

        if not input_reader.fieldnames:
            raise ValueError("CSV has no headers")

        normalized_headers = [normalize_header(h) for h in input_reader.fieldnames]

        output_stream = io.StringIO()
        writer = csv.DictWriter(output_stream, fieldnames=normalized_headers)
        writer.writeheader()

        row_count = 0

        # ---------- Clean & Write Rows ----------
        for row in input_reader:
            clean_row = {
                normalize_header(k): (v.strip() if v else "")
                for k, v in row.items()
            }

            # Skip fully empty rows
            if all(v == "" for v in clean_row.values()):
                continue

            writer.writerow(clean_row)
            row_count += 1

        cleaned_key = f"processed/cleaned/{os.path.basename(source_key)}"

        # ---------- Upload cleaned CSV ----------
        s3.put_object(
            Bucket=processed_bucket,
            Key=cleaned_key,
            Body=output_stream.getvalue().encode("utf-8"),
        )

        logger.info(
            "CleanData completed",
            **ctx,
            cleaned_key=cleaned_key,
            rows=row_count,
            status="SUCCESS"
        )

        return {
            "status": "cleaned",
            "bucket": processed_bucket,
            "key": cleaned_key,
            "correlation_id": correlation_id,
            "rows": row_count
        }

    except Exception as e:
        logger.error("CleanData failed", **ctx, error=str(e))
        raise

