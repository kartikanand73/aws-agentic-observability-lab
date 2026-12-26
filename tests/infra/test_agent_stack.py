import json

import pytest

from infra.config import EnvConfig
from tests.infra.test_processing_stack import LOGS, XRAY, actions_for
from tests.infra.test_stack import build, resources


@pytest.fixture(scope="module")
def template():
    return build(analyzer="agentcore")


def test_agent_role_is_exact_and_cannot_touch_the_pipeline(template):
    [policy] = resources(template, "AWS::IAM::Policy", phase=3)
    statements = {s["Sid"]: s for s in policy["PolicyDocument"]["Statement"]}
    assert {k: set(v["Action"]) if isinstance(v["Action"], list) else {v["Action"]}
            for k, v in statements.items()} == {
        "CallOneModel": {"bedrock:InvokeModel", "bedrock:InvokeModelWithResponseStream"},
        "ReadClaimVersions": {"s3:GetObjectVersion"},
        "WriteOwnLogs": LOGS | {"logs:CreateLogGroup", "logs:DescribeLogStreams"},
        "WriteTraces": XRAY | {"xray:GetSamplingRules", "xray:GetSamplingTargets"},
    }  # fmt: skip
    wildcard = [k for k, v in statements.items() if v["Resource"] == "*"]
    assert wildcard == ["WriteTraces"]
    models = json.dumps(statements["CallOneModel"]["Resource"])
    assert models.count("nova-2-lite") == 4 and "/*" not in models


def test_only_agentcore_in_this_account_can_use_the_role(template):
    [role] = resources(template, "AWS::IAM::Role", phase=3)
    [trust] = role["AssumeRolePolicyDocument"]["Statement"]
    assert trust["Principal"] == {"Service": "bedrock-agentcore.amazonaws.com"}
    assert trust["Condition"]["StringEquals"] == {"aws:SourceAccount": "123456789012"}


def test_runtime_settings(template):
    [runtime] = resources(template, "AWS::BedrockAgentCore::Runtime")
    assert runtime["AgentRuntimeName"] == "ai_obs_dev_claim_agent"
    code = runtime["AgentRuntimeArtifact"]["CodeConfiguration"]
    assert code["EntryPoint"] == ["opentelemetry-instrument", "serve.py"]
    environment = runtime["EnvironmentVariables"]
    assert environment["OTEL_SEMCONV_STABILITY_OPT_IN"] == "gen_ai_unredacted_attributes="
    assert environment["OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT"] == "false"
    assert environment["AWS_REDACT_SPAN_ATTRIBUTES"] == "aws.auth.account.access_key"


def test_worker_gains_only_permission_to_call_the_agent(template):
    before = actions_for(build(), "ProcessorRole")
    after = actions_for(template, "ProcessorRole")
    invoke = {"bedrock-agentcore:InvokeAgentRuntime"}
    assert after == before | {"InvokeAgent": invoke, "InvokeAgentEndpoint": invoke}


def test_switch_changes_only_the_worker_settings(template):
    def settings(source):
        [mapping] = resources(source, "AWS::Lambda::EventSourceMapping", phase=2)
        [queue] = [
            q
            for q in resources(source, "AWS::SQS::Queue", phase=2)
            if q["QueueName"] == "ai-obs-dev-processing"
        ]
        [worker] = [
            f
            for f in resources(source, "AWS::Lambda::Function", phase=2)
            if f["FunctionName"] == "ai-obs-dev-processor"
        ]
        analyzer = worker["Environment"]["Variables"].get("ANALYZER")
        return mapping["BatchSize"], queue["VisibilityTimeout"], worker["Timeout"], analyzer

    assert settings(build()) == (5, 120, 20, None)
    assert settings(template) == (1, 720, 120, "agentcore")


def test_worker_must_outlast_the_agent():
    with pytest.raises(ValueError, match="outlast the agent"):
        EnvConfig(env_name="dev", log_retention_days=14, analyzer="agentcore")
