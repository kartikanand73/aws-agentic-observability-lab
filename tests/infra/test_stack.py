import functools
import json
import re
import tempfile
from pathlib import Path

import aws_cdk as cdk
import pytest
from aws_cdk.assertions import Match, Template

from infra.config import load_config
from infra.stack import IngestionStack


@functools.cache
def fake_package():
    folder = Path(tempfile.mkdtemp())
    (folder / "serve.py").write_text("")
    return folder


def build(**context):
    config = load_config(context.get)
    stack = IngestionStack(
        # These tests only read the template. Copying the code would add nothing, and on Windows a
        # virus scanner can lock the copy while CDK renames it.
        cdk.App(context={"aws:cdk:disable-asset-staging": True}),
        "test",
        config=config,
        agent_package=fake_package(),
        env=cdk.Environment(account="123456789012", region="us-east-1"),
    )
    return Template.from_stack(stack)


@pytest.fixture(scope="module")
def template():
    return build()


def resources(template, type_, phase=None):
    """Later phases live under their own construct, so their IDs start with its name."""

    def phase_of(logical_id):
        name = re.match("Processing|Agent|Observability|", logical_id)[0]
        return {"Processing": 2, "Agent": 3, "Observability": 4}.get(name, 1)

    return [
        r["Properties"]
        for logical_id, r in template.find_resources(type_).items()
        if phase in (None, phase_of(logical_id))
    ]


def test_exact_resource_inventory(template):
    """Also proves CDK added no hidden helper Lambdas or roles."""
    counts: dict[str, int] = {}
    for resource in template.to_json()["Resources"].values():
        counts[resource["Type"]] = counts.get(resource["Type"], 0) + 1
    assert counts == {
        "AWS::S3::Bucket": 1,
        "AWS::S3::BucketPolicy": 1,
        "AWS::SQS::Queue": 5,
        "AWS::SQS::QueuePolicy": 5,
        "AWS::DynamoDB::Table": 2,
        "AWS::Logs::LogGroup": 4,
        "AWS::IAM::Role": 7,
        "AWS::IAM::Policy": 7,
        "AWS::BedrockAgentCore::Runtime": 1,
        "AWS::Lambda::Function": 4,
        "AWS::Lambda::EventSourceMapping": 2,
        "AWS::Events::Rule": 1,
        "AWS::Scheduler::Schedule": 2,
        "AWS::SNS::Topic": 1,
        "AWS::SNS::TopicPolicy": 1,
        "AWS::CloudWatch::Alarm": 23,
        "AWS::CloudWatch::Dashboard": 1,
        "AWS::Budgets::Budget": 1,
    }


def test_names_use_environment_prefix(template):
    names = {
        "AWS::S3::Bucket": "BucketName",
        "AWS::SQS::Queue": "QueueName",
        "AWS::DynamoDB::Table": "TableName",
        "AWS::Lambda::Function": "FunctionName",
        "AWS::Events::Rule": "Name",
        "AWS::IAM::Role": "RoleName",
    }
    for type_, prop in names.items():
        for properties in resources(template, type_):
            assert properties[prop].startswith("ai-obs-dev-")


def test_bucket_is_private_encrypted_versioned(template):
    template.has_resource_properties(
        "AWS::S3::Bucket",
        {
            "BucketEncryption": Match.any_value(),
            "VersioningConfiguration": {"Status": "Enabled"},
            "PublicAccessBlockConfiguration": {
                "BlockPublicAcls": True,
                "BlockPublicPolicy": True,
                "IgnorePublicAcls": True,
                "RestrictPublicBuckets": True,
            },
            "NotificationConfiguration": {"EventBridgeConfiguration": {"EventBridgeEnabled": True}},
        },
    )


def test_every_queue_is_encrypted(template):
    assert all(q["SqsManagedSseEnabled"] for q in resources(template, "AWS::SQS::Queue"))


def test_all_resource_policies_deny_plain_http(template):
    policies = resources(template, "AWS::SQS::QueuePolicy")
    policies += resources(template, "AWS::S3::BucketPolicy")
    for policy in policies:
        denies = [s for s in policy["PolicyDocument"]["Statement"] if s["Effect"] == "Deny"]
        assert denies[0]["Condition"] == {"Bool": {"aws:SecureTransport": "false"}}


def test_only_eventbridge_is_granted_send(template):
    for policy in resources(template, "AWS::SQS::QueuePolicy"):
        for statement in policy["PolicyDocument"]["Statement"]:
            if statement["Effect"] == "Allow":
                assert statement["Principal"] == {"Service": "events.amazonaws.com"}
                assert "aws:SourceArn" in statement["Condition"]["ArnEquals"]


def test_queue_retry_settings(template):
    [mapping] = resources(template, "AWS::Lambda::EventSourceMapping", phase=1)
    assert mapping["FunctionResponseTypes"] == ["ReportBatchItemFailures"]
    template.has_resource_properties(
        "AWS::SQS::Queue",
        {
            "QueueName": "ai-obs-dev-ingestion",
            "VisibilityTimeout": 90,
            "RedrivePolicy": Match.object_like({"maxReceiveCount": 5}),
        },
    )
    [rule] = resources(template, "AWS::Events::Rule")
    assert "DeadLetterConfig" in rule["Targets"][0]


def test_role_has_exactly_the_reviewed_permissions(template):
    [role] = resources(template, "AWS::IAM::Role", phase=1)
    assert "ManagedPolicyArns" not in role
    [policy] = resources(template, "AWS::IAM::Policy", phase=1)
    granted, wildcard = set(), set()
    for statement in policy["PolicyDocument"]["Statement"]:
        actions = statement["Action"]
        actions = {actions} if isinstance(actions, str) else set(actions)
        granted |= actions
        if statement["Resource"] == "*":
            wildcard |= actions
    xray = {"xray:PutTraceSegments", "xray:PutTelemetryRecords"}
    assert wildcard == xray
    assert granted == xray | {
        "s3:GetObjectVersion",
        "dynamodb:PutItem",
        "sqs:ReceiveMessage",
        "sqs:DeleteMessage",
        "sqs:GetQueueAttributes",
        "logs:CreateLogStream",
        "logs:PutLogEvents",
    }
    assert "claims/incoming/*" in json.dumps(policy)


def test_function_runtime_and_tracing(template):
    [function] = resources(template, "AWS::Lambda::Function", phase=1)
    assert function["Runtime"] == "python3.12"
    assert function["TracingConfig"] == {"Mode": "Active"}


def test_tracing_library_is_chosen_per_function():
    def settings(template):
        return {
            f["FunctionName"]: (f["Environment"]["Variables"]["TRACING_BACKEND"], len(f["Layers"]))
            for f in resources(template, "AWS::Lambda::Function")
        }

    assert set(settings(build()).values()) == {("otel", 2)}
    first = settings(build(otel_functions=("reconciler",)))
    assert first.pop("ai-obs-dev-reconciler") == ("otel", 2)
    assert set(first.values()) == {("xray", 1)}


def test_log_retention_is_configurable():
    groups = resources(build(log_retention_days=30), "AWS::Logs::LogGroup")
    assert [group["RetentionInDays"] for group in groups] == [30] * 4


@pytest.mark.parametrize(
    "bad",
    [
        {"log_retention_days": 13},
        {"env": "Prod_1"},
        {"claim_review_threshold": "lots"},
        {"claim_review_threshold": "-1"},
        {"analyzer": "magic"},
        {"otel_functions": "reconciler,typo"},
    ],
)
def test_bad_configuration_is_refused(bad):
    with pytest.raises(ValueError):
        load_config(bad.get)
