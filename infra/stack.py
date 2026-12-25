"""S3 -> EventBridge -> SQS -> Lambda -> DynamoDB."""

from pathlib import Path
from typing import Any

import aws_cdk as cdk
from aws_cdk import aws_dynamodb as dynamodb
from aws_cdk import aws_events as events
from aws_cdk import aws_events_targets as targets
from aws_cdk import aws_iam as iam
from aws_cdk import aws_lambda as lambda_
from aws_cdk import aws_logs as logs
from aws_cdk import aws_s3 as s3
from aws_cdk import aws_sqs as sqs
from constructs import Construct

from infra.config import POWERTOOLS_LAYER_ARN, EnvConfig

SRC_DIR = str(Path(__file__).resolve().parent.parent / "src")


class IngestionStack(cdk.Stack):
    def __init__(self, scope: Construct, id_: str, *, config: EnvConfig, **kwargs: Any) -> None:
        super().__init__(scope, id_, **kwargs)
        self.config = config
        cdk.Tags.of(self).add("project", "aws-agentic-observability-lab")
        cdk.Tags.of(self).add("environment", config.env_name)

        bucket = self._bucket()
        queue, dlq, events_dlq = self._queues()
        table = self._table()
        log_group = logs.LogGroup(
            self,
            "IngestionLogs",
            log_group_name=f"/aws/lambda/{config.prefix}-ingestion",
            retention=logs.RetentionDays(_retention_name(config.log_retention_days)),
            removal_policy=cdk.RemovalPolicy.DESTROY,
        )
        role = self._role(bucket, queue, table, log_group)
        function = self._function(role, table, log_group)

        lambda_.EventSourceMapping(
            self,
            "IngestionMapping",
            target=function,
            event_source_arn=queue.queue_arn,
            batch_size=config.batch_size,
            max_concurrency=config.max_concurrency,
            report_batch_item_failures=True,
        )
        rule = self._rule(bucket, queue, events_dlq)
        self._acknowledge_findings(bucket, events_dlq, role, function)

        for name, value in {
            "BucketName": bucket.bucket_name,
            "QueueUrl": queue.queue_url,
            "DlqUrl": dlq.queue_url,
            "EventsDlqUrl": events_dlq.queue_url,
            "TableName": table.table_name,
            "FunctionName": function.function_name,
            "LogGroupName": log_group.log_group_name,
            "RuleName": rule.rule_name,
        }.items():
            cdk.CfnOutput(self, name, value=value)

    def _bucket(self) -> s3.Bucket:
        bucket = s3.Bucket(
            self,
            "ClaimsBucket",
            bucket_name=f"{self.config.prefix}-claims-{self.account}-{self.region}",
            versioned=True,  # the version ID is part of the correlation ID
            encryption=s3.BucketEncryption.S3_MANAGED,
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            object_ownership=s3.ObjectOwnership.BUCKET_OWNER_ENFORCED,
            enforce_ssl=True,
            removal_policy=cdk.RemovalPolicy.DESTROY,
            lifecycle_rules=[
                s3.LifecycleRule(abort_incomplete_multipart_upload_after=cdk.Duration.days(1))
            ],
        )
        # event_bridge_enabled=True would add a helper Lambda and role; the L1 property does not.
        cfn_bucket = bucket.node.default_child
        assert isinstance(cfn_bucket, s3.CfnBucket)  # noqa: S101
        cfn_bucket.notification_configuration = s3.CfnBucket.NotificationConfigurationProperty(
            event_bridge_configuration=s3.CfnBucket.EventBridgeConfigurationProperty(
                event_bridge_enabled=True
            )
        )
        return bucket

    def _queues(self) -> tuple[sqs.Queue, sqs.Queue, sqs.Queue]:
        def dead_letter(id_: str, suffix: str) -> sqs.Queue:
            return sqs.Queue(
                self,
                id_,
                queue_name=f"{self.config.prefix}-{suffix}",
                encryption=sqs.QueueEncryption.SQS_MANAGED,
                enforce_ssl=True,
                retention_period=cdk.Duration.days(14),
            )

        dlq = dead_letter("IngestionDlq", "ingestion-dlq")
        events_dlq = dead_letter("EventsDlq", "events-dlq")
        queue = sqs.Queue(
            self,
            "IngestionQueue",
            queue_name=f"{self.config.prefix}-ingestion",
            encryption=sqs.QueueEncryption.SQS_MANAGED,
            enforce_ssl=True,
            visibility_timeout=cdk.Duration.seconds(self.config.visibility_timeout_seconds),
            retention_period=cdk.Duration.days(4),
            dead_letter_queue=sqs.DeadLetterQueue(
                queue=dlq, max_receive_count=self.config.max_receive_count
            ),
        )
        return queue, dlq, events_dlq

    def _table(self) -> dynamodb.Table:
        return dynamodb.Table(
            self,
            "JobsTable",
            table_name=f"{self.config.prefix}-jobs",
            partition_key=dynamodb.Attribute(name="job_id", type=dynamodb.AttributeType.STRING),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            # DEFAULT is the AWS-owned key: always encrypted, no key cost.
            encryption=dynamodb.TableEncryption.DEFAULT,
            point_in_time_recovery_specification=dynamodb.PointInTimeRecoverySpecification(
                point_in_time_recovery_enabled=True
            ),
            removal_policy=cdk.RemovalPolicy.DESTROY,
        )

    def _role(
        self, bucket: s3.Bucket, queue: sqs.Queue, table: dynamodb.Table, log_group: logs.LogGroup
    ) -> iam.Role:
        role = iam.Role(
            self,
            "IngestionRole",
            role_name=f"{self.config.prefix}-ingestion-role",
            assumed_by=iam.ServicePrincipal("lambda.amazonaws.com"),
        )
        grants: list[tuple[str, list[str], str]] = [
            (
                "ReadClaimVersions",
                ["s3:GetObjectVersion"],
                bucket.arn_for_objects(f"{self.config.incoming_prefix}*"),
            ),
            ("CreateJobs", ["dynamodb:PutItem"], table.table_arn),
            (
                "ConsumeQueue",
                ["sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:GetQueueAttributes"],
                queue.queue_arn,
            ),
            # log_group_arn already ends in ":*", which covers its streams.
            ("WriteLogs", ["logs:CreateLogStream", "logs:PutLogEvents"], log_group.log_group_arn),
        ]
        for sid, actions, resource in grants:
            role.add_to_policy(iam.PolicyStatement(sid=sid, actions=actions, resources=[resource]))
        # Tracing.ACTIVE adds xray:PutTraceSegments and xray:PutTelemetryRecords on "*".
        return role

    def _function(
        self, role: iam.Role, table: dynamodb.Table, log_group: logs.LogGroup
    ) -> lambda_.Function:
        return lambda_.Function(
            self,
            "IngestionFunction",
            function_name=f"{self.config.prefix}-ingestion",
            description="Validates claim files and records one job per S3 object version",
            runtime=lambda_.Runtime.PYTHON_3_12,
            architecture=lambda_.Architecture.ARM_64,
            handler="ingestion.handler.handler",
            code=lambda_.Code.from_asset(SRC_DIR, exclude=["**/__pycache__", "**/*.pyc"]),
            layers=[
                lambda_.LayerVersion.from_layer_version_arn(
                    self, "PowertoolsLayer", POWERTOOLS_LAYER_ARN
                )
            ],
            role=role,
            log_group=log_group,
            logging_format=lambda_.LoggingFormat.JSON,
            application_log_level_v2=lambda_.ApplicationLogLevel.INFO,
            system_log_level_v2=lambda_.SystemLogLevel.INFO,
            tracing=lambda_.Tracing.ACTIVE,
            timeout=cdk.Duration.seconds(self.config.function_timeout_seconds),
            memory_size=512,
            environment={
                "TABLE_NAME": table.table_name,
                "ENVIRONMENT": self.config.env_name,
                "MAX_OBJECT_BYTES": str(self.config.max_object_bytes),
                "POWERTOOLS_SERVICE_NAME": f"{self.config.prefix}-ingestion",
                # Payloads and responses must never reach X-Ray or the logs.
                "POWERTOOLS_TRACER_CAPTURE_RESPONSE": "false",
                "POWERTOOLS_TRACER_CAPTURE_ERROR": "false",
                "POWERTOOLS_LOGGER_LOG_EVENT": "false",
            },
        )

    def _rule(self, bucket: s3.Bucket, queue: sqs.Queue, events_dlq: sqs.Queue) -> events.Rule:
        rule = events.Rule(
            self,
            "ClaimCreatedRule",
            rule_name=f"{self.config.prefix}-claim-created",
            description="Routes new claim JSON objects to the ingestion queue",
            event_pattern=events.EventPattern(
                source=["aws.s3"],
                detail_type=["Object Created"],
                detail={
                    "bucket": {"name": [bucket.bucket_name]},
                    "object": {"key": [{"wildcard": f"{self.config.incoming_prefix}*.json"}]},
                },
            ),
        )
        rule.add_target(targets.SqsQueue(queue, dead_letter_queue=events_dlq))
        return rule

    def _acknowledge_findings(
        self, bucket: s3.Bucket, events_dlq: sqs.Queue, role: iam.Role, function: lambda_.Function
    ) -> None:
        """Accepted cdk-nag findings, each as narrow as possible. Anything new fails synth."""
        bucket_id = self.get_logical_id(bucket.node.default_child)  # type: ignore[arg-type]
        claims_path = f"<{bucket_id}.Arn>/{self.config.incoming_prefix}*"
        accepted: list[tuple[Construct, str, str]] = [
            (bucket, "S1", "Lab bucket with synthetic data; access logs need a second bucket."),
            (events_dlq, "SQS3", "This is a DLQ: its source is an EventBridge target, not SQS."),
            (role, f"IAM5[Resource::{claims_path}]", "Object keys vary; limited to one prefix."),
            (role, "IAM5[Resource::*]", "X-Ray write actions have no resource-level scoping."),
            (function, "L1", "Python 3.12 is a project requirement."),
        ]
        for construct, rule, reason in accepted:
            cdk.Validations.of(construct).acknowledge(
                cdk.Acknowledgment(id=f"AwsSolutions::AwsSolutions-{rule}", reason=reason)
            )


def _retention_name(days: int) -> str:
    names = {
        1: "ONE_DAY", 3: "THREE_DAYS", 5: "FIVE_DAYS", 7: "ONE_WEEK", 14: "TWO_WEEKS",
        30: "ONE_MONTH", 60: "TWO_MONTHS", 90: "THREE_MONTHS", 120: "FOUR_MONTHS",
        150: "FIVE_MONTHS", 180: "SIX_MONTHS", 365: "ONE_YEAR",
    }  # fmt: skip
    return names[days]
