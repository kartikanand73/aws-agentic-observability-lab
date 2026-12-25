"""CDK entry point. Phase 1 only."""

import os

import aws_cdk as cdk
from cdk_nag import AwsSolutionsChecks

from infra.agent import PACKAGE_DIR
from infra.config import load_config
from infra.stack import IngestionStack

app = cdk.App()
config = load_config(app.node.try_get_context)
IngestionStack(
    app,
    f"{config.prefix}-ingestion",
    config=config,
    agent_package=PACKAGE_DIR,
    env=cdk.Environment(account=os.getenv("CDK_DEFAULT_ACCOUNT"), region=config.region),
)
# Security checks run on every synth and fail it on an unacknowledged error.
cdk.Validations.of(app).add_plugins(AwsSolutionsChecks(app))
app.synth()
