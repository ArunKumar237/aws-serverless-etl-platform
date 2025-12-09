from aws_cdk import Stack
from constructs import Construct

class StorageStack(Stack):
    def __init__(self, scope: Construct, id: str, config: dict, **kwargs):
        super().__init__(scope, id, **kwargs)

        # placeholder - real infra will be added in Phase 2
        pass
