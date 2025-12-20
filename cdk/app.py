import json
import os
from aws_cdk import App, Environment
from stacks.processing_stack import ProcessingStack
from stacks.security_stack import SecurityStack
from stacks.storage_stack import StorageStack

app = App()

stage = app.node.try_get_context("stage") or "dev"

config_path = f"./config/{stage}.json"
with open(config_path) as f:
    config = json.load(f)

env = Environment(region=config["region"])

security = SecurityStack(
    app, 
    f"ETLSecurityStack-{stage}", 
    config, 
    env=env
)

storage = StorageStack(
    app, 
    f"ETLStorageStack-{stage}", 
    config=config, 
    kms_key=security.data_key, 
    env=env
)

processing = ProcessingStack(
    app,
    f"ETLProcessingStack-{stage}",
    config=config,
    kms_key=security.data_key,
    lookup_table=storage.lookup_table, 
    file_metadata_table=storage.metadata_table,
    env=env
)

app.synth()
