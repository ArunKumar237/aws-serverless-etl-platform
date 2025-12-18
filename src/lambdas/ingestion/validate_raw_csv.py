import boto3
import csv
import io
from shared.logger import logger
from shared.tracing import with_tracing
from shared.utils import generate_correlation_id
from shared.log_utils import extract_context

s3 = boto3.client("s3")


@with_tracing
def handler(event, context):
    # ---------- Context ----------
    ctx = extract_context(event)

    correlation_id = ctx.get("correlation_id") or generate_correlation_id()
    ctx["correlation_id"] = correlation_id
    logger.set_correlation_id(correlation_id)

    logger.info("ValidateRawCSV started", **ctx)

    bucket = ctx["bucket"]
    key = ctx["key"]

    # ---------- Ignore non-CSV ----------
    if not key or not key.endswith(".csv"):
        logger.info(
            "File ignored (not a CSV)",
            **ctx,
            reason="NOT_CSV"
        )
        return {
            "status": "ignored",
            "reason": "Not a CSV file",
            **ctx
        }

    try:
        # ---------- Read file ----------
        obj = s3.get_object(Bucket=bucket, Key=key)
        content = obj["Body"].read().decode("utf-8")

        csv_reader = csv.DictReader(io.StringIO(content))

        required_fields = ["customer_id", "policy_id", "amount"]

        # ---------- Validate headers ----------
        for field in required_fields:
            if field not in (csv_reader.fieldnames or []):
                raise ValueError(f"Missing required field: {field}")

        logger.info(
            "ValidateRawCSV success",
            **ctx,
            status="SUCCESS"
        )

        return {
            "status": "success",
            **ctx
        }

    except Exception as e:
        logger.error(
            "ValidateRawCSV failed",
            **ctx,
            error=str(e)
        )
        raise
