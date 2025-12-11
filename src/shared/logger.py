import json
import os
import time


class JsonLogger:
    def __init__(self):
        self.correlation_id = None
        self.lambda_name = os.getenv("AWS_LAMBDA_FUNCTION_NAME", "local")

    def set_correlation_id(self, cid):
        self.correlation_id = cid

    def _log(self, level, message, **kwargs):
        log_entry = {
            "timestamp": int(time.time() * 1000),
            "level": level,
            "message": message,
            "correlation_id": self.correlation_id,
            "lambda": self.lambda_name
        }
        log_entry.update(kwargs)
        print(json.dumps(log_entry))

    def info(self, message, **kwargs):
        self._log("INFO", message, **kwargs)

    def error(self, message, **kwargs):
        self._log("ERROR", message, **kwargs)

    def debug(self, message, **kwargs):
        self._log("DEBUG", message, **kwargs)


logger = JsonLogger()
