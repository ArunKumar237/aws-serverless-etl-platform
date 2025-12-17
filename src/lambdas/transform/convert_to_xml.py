import os
import boto3
import csv
import io
import xml.etree.ElementTree as ET
from shared.logger import logger
from shared.tracing import with_tracing

s3 = boto3.client("s3")


@with_tracing
def handler(event, context):
    correlation_id = event["correlation_id"]
    logger.set_correlation_id(correlation_id)

    # to extract base name for XML key
    enriched_key = event["enrich_result"]["Payload"]["key"]

    bucket = event["enrich_result"]["Payload"]["bucket"] 
    key = event["enrich_result"]["Payload"]["key"]

    curated_bucket = event["curated_bucket"]   # passed from Step Functions

    logger.info("Starting CSV to XML conversion", bucket=bucket, key=key)

    try:
        # ------------------------
        # 1. Read enriched CSV
        # ------------------------
        obj = s3.get_object(Bucket=bucket, Key=key)
        csv_text = obj["Body"].read().decode("utf-8")

        reader = csv.DictReader(io.StringIO(csv_text))

        # ------------------------
        # 2. Build XML document
        # ------------------------
        root = ET.Element("Records")

        for row in reader:
            record_el = ET.SubElement(root, "Record")
            for field, value in row.items():
                field_el = ET.SubElement(record_el, field)
                field_el.text = value or ""

        xml_bytes = ET.tostring(root, encoding="utf-8")

        # Determine XML output key
        xml_key = xml_key = f"curated/{os.path.splitext(os.path.basename(enriched_key))[0]}.xml"

        # ------------------------
        # 3. Upload XML to curated bucket
        # ------------------------
        s3.put_object(
            Bucket=curated_bucket,
            Key=xml_key,
            Body=xml_bytes,
            ContentType="application/xml"
        )

        logger.info("XML conversion complete", xml_key=xml_key)

        return {
            "status": "xml_generated",
            "bucket": curated_bucket,
            "key": xml_key,
            "correlation_id": correlation_id
        }

    except Exception as e:
        logger.error("XML conversion failed", error=str(e))
        raise e
