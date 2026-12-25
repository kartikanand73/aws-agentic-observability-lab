"""One definition of how every Lambda function in this lab is configured."""

from collections.abc import Mapping
from pathlib import Path

import aws_cdk as cdk
from aws_cdk import aws_iam as iam
from aws_cdk import aws_lambda as lambda_
from aws_cdk import aws_logs as logs
from constructs import Construct

SRC_DIR = str(Path(__file__).resolve().parent.parent / "src")


def function_log_group(
    scope: Construct, id_: str, function_name: str, retention_days: int
) -> logs.LogGroup:
    names = {
        1: "ONE_DAY", 3: "THREE_DAYS", 5: "FIVE_DAYS", 7: "ONE_WEEK", 14: "TWO_WEEKS",
        30: "ONE_MONTH", 60: "TWO_MONTHS", 90: "THREE_MONTHS", 120: "FOUR_MONTHS",
        150: "FIVE_MONTHS", 180: "SIX_MONTHS", 365: "ONE_YEAR",
    }  # fmt: skip
    return logs.LogGroup(
        scope,
        id_,
        log_group_name=f"/aws/lambda/{function_name}",
        retention=logs.RetentionDays(names[retention_days]),
        removal_policy=cdk.RemovalPolicy.DESTROY,
    )


def python_function(
    scope: Construct,
    id_: str,
    *,
    name: str,
    description: str,
    handler: str,
    role: iam.Role,
    log_group: logs.LogGroup,
    layer: lambda_.ILayerVersion,
    timeout_seconds: int,
    environment: Mapping[str, str],
) -> lambda_.Function:
    return lambda_.Function(
        scope,
        id_,
        function_name=name,
        description=description,
        runtime=lambda_.Runtime.PYTHON_3_12,
        architecture=lambda_.Architecture.ARM_64,
        handler=handler,
        code=lambda_.Code.from_asset(SRC_DIR, exclude=["**/__pycache__", "**/*.pyc"]),
        layers=[layer],
        role=role,
        log_group=log_group,
        logging_format=lambda_.LoggingFormat.JSON,
        application_log_level_v2=lambda_.ApplicationLogLevel.INFO,
        system_log_level_v2=lambda_.SystemLogLevel.INFO,
        tracing=lambda_.Tracing.ACTIVE,
        timeout=cdk.Duration.seconds(timeout_seconds),
        memory_size=512,
        environment={
            **environment,
            "POWERTOOLS_SERVICE_NAME": name,
            # Payloads and responses must never reach X-Ray or the logs.
            "POWERTOOLS_TRACER_CAPTURE_RESPONSE": "false",
            "POWERTOOLS_TRACER_CAPTURE_ERROR": "false",
            "POWERTOOLS_LOGGER_LOG_EVENT": "false",
        },
    )
