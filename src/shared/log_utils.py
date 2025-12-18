def extract_context(event):
    return {
        "bucket": event.get("bucket"),
        "key": event.get("key"),
        "correlation_id": event.get("correlation_id")
    }
