import functools
from aws_xray_sdk.core import xray_recorder
from aws_xray_sdk.core import patch_all

# Patch all supported libraries (boto3, requests, etc.)
patch_all()


def with_tracing(func):
    @functools.wraps(func)
    def wrapper(event, context):
        segment = xray_recorder.begin_subsegment(func.__name__)
        try:
            result = func(event, context)
            return result
        finally:
            xray_recorder.end_subsegment()
    return wrapper
