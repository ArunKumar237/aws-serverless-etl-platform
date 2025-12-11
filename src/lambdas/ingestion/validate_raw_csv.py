import boto3
import csv
import io
from shared.logger import logger
from shared.tracing import with_tracing
from shared.utils import generate_correlation_id


s3 = boto3.client("s3")


@with_tracing
def handler(event, context):
    correlation_id = event.get("correlation_id") or generate_correlation_id()
    logger.set_correlation_id(correlation_id)

    bucket = event["bucket"]
    key = event["key"]

    logger.info("Validating CSV file", bucket=bucket, key=key)

    try:
        obj = s3.get_object(Bucket=bucket, Key=key)
        content = obj["Body"].read().decode("utf-8")

        csv_reader = csv.DictReader(io.StringIO(content))

        required_fields = ["customer_id", "policy_id", "amount"]  # example

        # Validate header
        for field in required_fields:
            if field not in csv_reader.fieldnames:
                raise ValueError(f"Missing required field: {field}")

        logger.info("CSV validation successful")

        return {
            "status": "success",
            "bucket": bucket,
            "key": key,
            "correlation_id": correlation_id
        }

    except Exception as e:
        logger.error("Validation failed", error=str(e))
        raise e
