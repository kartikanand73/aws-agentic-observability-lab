"""The CDK stack as a plain template, built without an AWS account."""

import json
import re
import sys
import tempfile
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import aws_cdk as cdk
from aws_cdk.assertions import Template

from scripts._common import REGION, ROOT

sys.path.insert(0, str(ROOT / "src"))
from infra.config import load_config  # noqa: E402
from infra.stack import IngestionStack  # noqa: E402

ACCOUNT = "123456789012"
RUNTIME_ID = "RUNTIME_ID"


def cdk_template(**context: Any) -> dict[str, Any]:
    package = Path(tempfile.mkdtemp())
    (package / "serve.py").touch()
    stack = IngestionStack(
        cdk.App(context={"aws:cdk:disable-asset-staging": True}),
        "template",
        config=load_config({"analyzer": "agentcore", **context}.get),
        agent_package=package,
        env=cdk.Environment(account=ACCOUNT, region=REGION),
    )
    return resolve(Template.from_stack(stack).to_json())


_NAMES = {
    "AWS::S3::Bucket": ("BucketName", "arn:aws:s3:::{name}"),
    "AWS::SQS::Queue": ("QueueName", "arn:aws:sqs:{r}:{a}:{name}"),
    "AWS::DynamoDB::Table": ("TableName", "arn:aws:dynamodb:{r}:{a}:table/{name}"),
    "AWS::Logs::LogGroup": ("LogGroupName", "arn:aws:logs:{r}:{a}:log-group:{name}:*"),
    "AWS::IAM::Role": ("RoleName", "arn:aws:iam::{a}:role/{name}"),
    "AWS::Lambda::Function": ("FunctionName", "arn:aws:lambda:{r}:{a}:function:{name}"),
    "AWS::Events::Rule": ("Name", "arn:aws:events:{r}:{a}:rule/{name}"),
    "AWS::SNS::Topic": ("TopicName", "arn:aws:sns:{r}:{a}:{name}"),
    "AWS::CloudWatch::Alarm": ("AlarmName", "arn:aws:cloudwatch:{r}:{a}:alarm:{name}"),
    "AWS::CloudWatch::Dashboard": ("DashboardName", ""),
}


def resolve(template: Mapping[str, Any]) -> dict[str, Any]:
    """Replace references with the names and ARNs that AWS would give. All names here are fixed."""
    resources = template["Resources"]

    def value(logical_id: str, attribute: str | None) -> str:
        if logical_id == "AWS::Region":
            return REGION
        if logical_id == "AWS::AccountId":
            return ACCOUNT
        resource = resources[logical_id]
        if resource["Type"] == "AWS::BedrockAgentCore::Runtime":
            base = f"arn:aws:bedrock-agentcore:{REGION}:{ACCOUNT}:runtime/"
            return RUNTIME_ID if attribute == "AgentRuntimeId" else base + RUNTIME_ID
        key, arn = _NAMES[resource["Type"]]
        name = str(resource["Properties"][key])
        wants_arn = attribute == "Arn" or (attribute is None and "SNS" in resource["Type"])
        if resource["Type"] == "AWS::SQS::Queue" and attribute is None:
            return f"https://sqs.{REGION}.amazonaws.com/{ACCOUNT}/{name}"
        return arn.format(name=name, r=REGION, a=ACCOUNT) if wants_arn else name

    def walk(node: Any) -> Any:
        if isinstance(node, dict):
            if set(node) == {"Ref"}:
                return value(node["Ref"], None)
            if set(node) == {"Fn::GetAtt"}:
                return value(*node["Fn::GetAtt"])
            if set(node) == {"Fn::Join"}:
                separator, parts = node["Fn::Join"]
                return separator.join(str(walk(p)) for p in parts)
            return {k: walk(v) for k, v in node.items()}
        return [walk(v) for v in node] if isinstance(node, list) else node

    return {"Resources": walk(resources), "Outputs": walk(template.get("Outputs", {}))}


def dashboard_template() -> str:
    """The dashboard with Terraform placeholders instead of names."""
    resources = cdk_template(env="dev")["Resources"].values()
    [body] = [
        r["Properties"]["DashboardBody"]
        for r in resources
        if r["Type"] == "AWS::CloudWatch::Dashboard"
    ]
    text = json.dumps(json.loads(body), indent=1)
    runtime = f"arn:aws:bedrock-agentcore:{REGION}:{ACCOUNT}:runtime/{RUNTIME_ID}"
    for found, placeholder in (
        (runtime, "${agent_runtime_arn}"),
        ("ai_obs_dev_claim_agent", "${agent_name}"),
        ("ai-obs-dev", "${prefix}"),
        (ACCOUNT, "${account}"),
        (REGION, "${region}"),
    ):
        text = text.replace(found, placeholder)
    return re.sub(r'("environment",\s*)"dev"', r'\1"${environment}"', text) + "\n"
