import os
import boto3
import csv
import io
import xml.etree.ElementTree as ET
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

    processed_bucket = event["enrich_result"]["bucket"]
    processed_key = event["enrich_result"]["key"]
    curated_bucket = event["curated_bucket"]

    ctx.update({
        "processed_bucket": processed_bucket,
        "processed_key": processed_key,
        "curated_bucket": curated_bucket
    })

    logger.info(
        "ConvertToXML started",
        **ctx
    )

    try:
        # ---------- Read enriched CSV ----------
        obj = s3.get_object(Bucket=processed_bucket, Key=processed_key)
        csv_text = obj["Body"].read().decode("utf-8")

        reader = csv.DictReader(io.StringIO(csv_text))
        rows = list(reader)

        if not rows:
            logger.info(
                "No rows to convert",
                **ctx,
                status="NO_DATA"
            )
            return {
                "status": "NO_DATA",
                "bucket": processed_bucket,
                "key": processed_key,
                "correlation_id": correlation_id
            }

        # ---------- Build XML ----------
        root = ET.Element("Records")

        for row in rows:
            record = ET.SubElement(root, "Record")
            for k, v in row.items():
                field = ET.SubElement(record, k)
                field.text = v or ""

        xml_bytes = ET.tostring(root, encoding="utf-8")

        xml_key = f"curated/{os.path.splitext(os.path.basename(processed_key))[0]}.xml"

        # ---------- Upload XML ----------
        s3.put_object(
            Bucket=curated_bucket,
            Key=xml_key,
            Body=xml_bytes,
            ContentType="application/xml"
        )

        logger.info(
            "ConvertToXML completed",
            **ctx,
            xml_key=xml_key,
            records=len(rows),
            status="SUCCESS"
        )

        return {
            "status": "SUCCESS",
            "bucket": curated_bucket,
            "key": xml_key,
            "records": len(rows),
            "correlation_id": correlation_id
        }

    except Exception as e:
        logger.error(
            "ConvertToXML failed",
            **ctx,
            error=str(e)
        )
        raise
