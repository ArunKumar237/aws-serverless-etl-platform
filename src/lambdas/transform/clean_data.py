import boto3
import csv
import io
import os
from shared.logger import logger
from shared.tracing import with_tracing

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
    correlation_id = event["correlation_id"]
    logger.set_correlation_id(correlation_id)

    source_bucket = event["bucket"]
    source_key = event["key"]

    processed_bucket = event["processed_bucket"]

    logger.info("Cleaning CSV data", bucket=source_bucket, key=source_key)

    try:
        # Read original S3 file
        response = s3.get_object(Bucket=source_bucket, Key=source_key)
        csv_content = response["Body"].read().decode("utf-8")

        output_stream = io.StringIO()
        writer = None

        input_reader = csv.DictReader(io.StringIO(csv_content))

        # Normalize headers
        normalized_headers = [normalize_header(h) for h in input_reader.fieldnames]

        writer = csv.DictWriter(output_stream, fieldnames=normalized_headers)
        writer.writeheader()

        # Clean rows
        for row in input_reader:
            clean_row = {normalize_header(k): (v.strip() if v else "") for k, v in row.items()}

            # Skip rows that are fully empty
            if all(v == "" for v in clean_row.values()):
                continue

            writer.writerow(clean_row)

        cleaned_key = cleaned_key = f"processed/cleaned/{os.path.basename(source_key)}"

        # Upload cleaned file
        s3.put_object(
            Bucket=processed_bucket,
            Key=cleaned_key,
            Body=output_stream.getvalue().encode("utf-8"),
        )

        logger.info("Cleaned data uploaded successfully", cleaned_key=cleaned_key)

        return {
            "status": "cleaned",
            "bucket": processed_bucket,
            "key": cleaned_key,
            "correlation_id": correlation_id
        }

    except Exception as e:
        logger.error("Cleaning failed", error=str(e))
        raise e
