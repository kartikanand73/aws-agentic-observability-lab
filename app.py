"""CDK entry point."""

import os
import sys
from pathlib import Path

import aws_cdk as cdk
from cdk_nag import AwsSolutionsChecks

# The stack and the functions share the metric catalog.
sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))
from infra.agent import PACKAGE_DIR  # noqa: E402
from infra.config import load_config  # noqa: E402
from infra.stack import IngestionStack  # noqa: E402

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
