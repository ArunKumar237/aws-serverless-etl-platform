from aws_cdk import (
    Stack,
    aws_kms as kms
)
from constructs import Construct


class SecurityStack(Stack):
    def __init__(self, scope: Construct, id: str, config: dict, **kwargs):
        super().__init__(scope, id, **kwargs)

        self.data_key = kms.Key(
            self,
            "ETLDataKey",
            enable_key_rotation=True,
            description=f"KMS key for encrypting storage and metadata for {config['env']} environment",
        )
