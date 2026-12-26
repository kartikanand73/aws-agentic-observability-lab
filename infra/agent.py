"""Phase 3: the claims agent in Amazon Bedrock AgentCore Runtime."""

from pathlib import Path

import aws_cdk as cdk
from aws_cdk import aws_bedrockagentcore as agentcore
from aws_cdk import aws_iam as iam
from aws_cdk import aws_s3 as s3
from aws_cdk import aws_s3_assets as assets
from constructs import Construct

from infra.config import REDACTED_ATTRIBUTE, EnvConfig
from shared.metric_catalog import NAMESPACE

PACKAGE_DIR = Path(__file__).resolve().parent.parent / "build" / "agent"
MODEL = "amazon.nova-2-lite-v1:0"
INFERENCE_PROFILE = f"us.{MODEL}"
# The US profile may run a request in any of these regions.
MODEL_REGIONS = ("us-east-1", "us-east-2", "us-west-2")
LOG_GROUPS = "/aws/bedrock-agentcore/runtimes"


class ClaimAgent(Construct):
    def __init__(
        self, scope: Construct, id_: str, *, config: EnvConfig, bucket: s3.Bucket, package: Path
    ) -> None:
        super().__init__(scope, id_)
        if not (package / "serve.py").exists():
            raise FileNotFoundError(
                f"{package} is missing: run `uv run python -m scripts.build_agent` first"
            )
        self._stack = cdk.Stack.of(self)
        role = self._role(config, bucket)
        code = assets.Asset(self, "Code", path=str(package))
        properties = agentcore.CfnRuntime
        runtime = agentcore.CfnRuntime(
            self,
            "Runtime",
            agent_runtime_name=config.agent_name,
            description="Summarizes synthetic claims and flags what a person should check",
            role_arn=role.role_arn,
            agent_runtime_artifact=properties.AgentRuntimeArtifactProperty(
                code_configuration=properties.CodeConfigurationProperty(
                    code=properties.CodeProperty(
                        s3=properties.S3LocationProperty(
                            bucket=code.s3_bucket_name, prefix=code.s3_object_key
                        )
                    ),
                    entry_point=["opentelemetry-instrument", "serve.py"],
                    runtime="PYTHON_3_12",
                )
            ),
            # Callers need IAM permission; the agent itself reaches AWS services over HTTPS.
            network_configuration=properties.NetworkConfigurationProperty(network_mode="PUBLIC"),
            lifecycle_configuration=properties.LifecycleConfigurationProperty(
                idle_runtime_session_timeout=config.agent_idle_seconds,
                max_lifetime=config.agent_max_lifetime_seconds,
            ),
            environment_variables={
                "ENVIRONMENT": config.env_name,
                "MODEL_ID": INFERENCE_PROFILE,
                "CLAIM_REVIEW_THRESHOLD": str(config.claim_review_threshold),
                "POWERTOOLS_SERVICE_NAME": f"{config.prefix}-claim-agent",
                # Keep the agent's spans with everyone else's, in aws/spans.
                "UNIFIED_TRACES_DESTINATION_ENABLED": "false",
                "OTEL_SEMCONV_STABILITY_OPT_IN": "gen_ai_unredacted_attributes=",
                "OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT": "false",
                # Strands labels its own metrics with an ID per tool call and per turn, which
                # creates new billed metrics for every claim. shared.metrics replaces them.
                "OTEL_METRICS_EXPORTER": "none",
                "AWS_REDACT_SPAN_ATTRIBUTES": REDACTED_ATTRIBUTE,
                "POWERTOOLS_METRICS_NAMESPACE": NAMESPACE,
                **config.fault_environment,
            },
        )
        # The runtime is validated at creation, so its permissions must exist first.
        runtime.node.add_dependency(role)
        self.runtime_arn = runtime.attr_agent_runtime_arn
        self.outputs = {
            "AgentRuntimeArn": self.runtime_arn,
            "AgentLogGroupName": f"{LOG_GROUPS}/{runtime.attr_agent_runtime_id}-DEFAULT",
        }

    def _role(self, config: EnvConfig, bucket: s3.Bucket) -> iam.Role:
        account, region = self._stack.account, self._stack.region
        role = iam.Role(
            self,
            "Role",
            role_name=f"{config.prefix}-claim-agent-role",
            assumed_by=iam.ServicePrincipal(
                "bedrock-agentcore.amazonaws.com",
                conditions={
                    "StringEquals": {"aws:SourceAccount": account},
                    "ArnLike": {"aws:SourceArn": f"arn:aws:bedrock-agentcore:{region}:{account}:*"},
                },
            ),
        )
        logs_arn = f"arn:aws:logs:{region}:{account}:log-group:{LOG_GROUPS}/{config.agent_name}-*"
        grants: list[tuple[str, list[str], list[str]]] = [
            (
                "CallOneModel",
                ["bedrock:InvokeModel", "bedrock:InvokeModelWithResponseStream"],
                [
                    f"arn:aws:bedrock:{region}:{account}:inference-profile/{INFERENCE_PROFILE}",
                    *[f"arn:aws:bedrock:{r}::foundation-model/{MODEL}" for r in MODEL_REGIONS],
                ],
            ),
            (
                "ReadClaimVersions",
                ["s3:GetObjectVersion"],
                [bucket.arn_for_objects(f"{config.incoming_prefix}*")],
            ),
            (
                "WriteOwnLogs",
                [
                    "logs:CreateLogGroup",
                    "logs:CreateLogStream",
                    "logs:DescribeLogStreams",
                    "logs:PutLogEvents",
                ],
                [logs_arn],
            ),
            (
                "WriteTraces",
                [
                    "xray:PutTraceSegments",
                    "xray:PutTelemetryRecords",
                    "xray:GetSamplingRules",
                    "xray:GetSamplingTargets",
                ],
                ["*"],
            ),
        ]
        for sid, actions, resources in grants:
            role.add_to_policy(iam.PolicyStatement(sid=sid, actions=actions, resources=resources))

        bucket_id = self._stack.get_logical_id(bucket.node.default_child)  # type: ignore[arg-type]
        accepted = {
            f"<{bucket_id}.Arn>/{config.incoming_prefix}*": "Object keys vary; one prefix only.",
            logs_arn.replace(account, "<AWS::AccountId>")
            if cdk.Token.is_unresolved(account)
            else logs_arn: "AgentCore adds a generated ID to the log group name.",
            "*": "X-Ray actions have no resource-level scoping.",
        }
        for resource, reason in accepted.items():
            cdk.Validations.of(role).acknowledge(
                cdk.Acknowledgment(
                    id=f"AwsSolutions::AwsSolutions-IAM5[Resource::{resource}]", reason=reason
                )
            )
        return role
