"""One definition of how every Lambda function in this lab is configured."""

from collections.abc import Mapping
from pathlib import Path

import aws_cdk as cdk
from aws_cdk import aws_iam as iam
from aws_cdk import aws_lambda as lambda_
from aws_cdk import aws_logs as logs
from aws_cdk import aws_scheduler as scheduler
from constructs import Construct

from infra.config import ADOT_LAYER_ARN, REDACTED_ATTRIBUTE, EnvConfig
from shared.metric_catalog import NAMESPACE

Grant = tuple[str, list[str], str]
# These need links between traces. The layer's fast start silently drops links, so they load the
# full library, which starts slower.
NEEDS_LINKS = frozenset({"dispatcher", "processor"})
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


def tracing_environment(config: EnvConfig, suffix: str) -> dict[str, str]:
    if suffix not in config.otel_functions:
        return {"TRACING_BACKEND": "xray"}
    return {
        "TRACING_BACKEND": "otel",
        "AWS_LAMBDA_EXEC_WRAPPER": "/opt/otel-instrument",
        "OTEL_AWS_LAMBDA_FAST_START": "false" if suffix in NEEDS_LINKS else "true",
        # Application Signals would add its own metrics and charges.
        "OTEL_AWS_APPLICATION_SIGNALS_ENABLED": "false",
        # The layer sets these two only when Application Signals is on.
        "OTEL_PYTHON_DISTRO": "aws_distro",
        "OTEL_PYTHON_CONFIGURATOR": "aws_configurator",
        "AWS_REDACT_SPAN_ATTRIBUTES": REDACTED_ATTRIBUTE,
    }


def python_function(
    scope: Construct,
    id_: str,
    *,
    config: EnvConfig,
    suffix: str,
    description: str,
    handler: str,
    role: iam.Role,
    log_group: logs.LogGroup,
    layer: lambda_.ILayerVersion,
    timeout_seconds: int,
    environment: Mapping[str, str],
) -> lambda_.Function:
    name = f"{config.prefix}-{suffix}"
    layers = [layer]
    if suffix in config.otel_functions:
        # First, so Powertools' files win if both layers ever ship different versions.
        adot = lambda_.LayerVersion.from_layer_version_arn(scope, f"{id_}Adot", ADOT_LAYER_ARN)
        layers.insert(0, adot)
    return lambda_.Function(
        scope,
        id_,
        function_name=name,
        description=description,
        runtime=lambda_.Runtime.PYTHON_3_12,
        architecture=lambda_.Architecture.ARM_64,
        handler=handler,
        code=lambda_.Code.from_asset(SRC_DIR, exclude=["**/__pycache__", "**/*.pyc"]),
        layers=layers,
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
            **tracing_environment(config, suffix),
            "POWERTOOLS_SERVICE_NAME": name,
            "POWERTOOLS_METRICS_NAMESPACE": NAMESPACE,
            # Payloads and responses must never reach X-Ray or the logs.
            "POWERTOOLS_TRACER_CAPTURE_RESPONSE": "false",
            "POWERTOOLS_TRACER_CAPTURE_ERROR": "false",
            "POWERTOOLS_LOGGER_LOG_EVENT": "false",
        },
    )


def function_with_role(
    scope: Construct,
    id_: str,
    *,
    config: EnvConfig,
    suffix: str,
    description: str,
    handler: str,
    layer: lambda_.ILayerVersion,
    timeout_seconds: int,
    grants: list[Grant],
    environment: Mapping[str, str],
) -> lambda_.Function:
    """A function with its own log group and a role that has exactly `grants`."""
    name = f"{config.prefix}-{suffix}"
    log_group = function_log_group(scope, f"{id_}Logs", name, config.log_retention_days)
    role = iam.Role(
        scope,
        f"{id_}Role",
        role_name=f"{name}-role",
        assumed_by=iam.ServicePrincipal("lambda.amazonaws.com"),
    )
    logging: Grant = (
        "WriteLogs",
        ["logs:CreateLogStream", "logs:PutLogEvents"],
        log_group.log_group_arn,
    )
    for sid, actions, resource in [*grants, logging]:
        role.add_to_policy(iam.PolicyStatement(sid=sid, actions=actions, resources=[resource]))
    return python_function(
        scope,
        f"{id_}Function",
        config=config,
        suffix=suffix,
        description=description,
        handler=handler,
        role=role,
        log_group=log_group,
        layer=layer,
        timeout_seconds=timeout_seconds,
        environment=environment,
    )


def run_on_schedule(
    scope: Construct,
    *,
    schedule_id: str,
    role_id: str,
    sid: str,
    name: str,
    role_name: str,
    description: str,
    function: lambda_.Function,
    minutes: int,
) -> str:
    role = iam.Role(
        scope,
        role_id,
        role_name=role_name,
        assumed_by=iam.ServicePrincipal(
            "scheduler.amazonaws.com",
            conditions={"StringEquals": {"aws:SourceAccount": cdk.Stack.of(scope).account}},
        ),
    )
    role.add_to_policy(
        iam.PolicyStatement(
            sid=sid, actions=["lambda:InvokeFunction"], resources=[function.function_arn]
        )
    )
    schedule = scheduler.CfnSchedule(
        scope,
        schedule_id,
        name=name,
        description=description,
        schedule_expression=f"rate({minutes} minutes)",
        flexible_time_window=scheduler.CfnSchedule.FlexibleTimeWindowProperty(mode="OFF"),
        target=scheduler.CfnSchedule.TargetProperty(
            arn=function.function_arn,
            role_arn=role.role_arn,
            # A late start is pointless once the next one is due.
            retry_policy=scheduler.CfnSchedule.RetryPolicyProperty(
                maximum_event_age_in_seconds=minutes * 60 - 60,
                maximum_retry_attempts=2,
            ),
        ),
    )
    # Scheduler checks at creation that it may assume the role and use the permission.
    schedule.node.add_dependency(role)
    return name
