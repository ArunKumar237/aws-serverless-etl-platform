import json
import os
from aws_cdk import App, Environment
from stacks.storage_stack import StorageStack

app = App()

stage = app.node.try_get_context("stage") or "dev"

config_path = f"./config/{stage}.json"
with open(config_path) as f:
    config = json.load(f)

env = Environment(region=config["region"])

StorageStack(app, f"ETLStorageStack-{stage}", config=config, env=env)

app.synth()
