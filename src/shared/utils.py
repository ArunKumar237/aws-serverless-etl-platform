import uuid
import json


def generate_correlation_id():
    return str(uuid.uuid4())


def load_json_file(bucket, key, s3_client):
    response = s3_client.get_object(Bucket=bucket, Key=key)
    return json.loads(response["Body"].read().decode("utf-8"))
