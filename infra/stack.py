"""Phase 1: S3 -> EventBridge -> SQS -> ingestion Lambda -> DynamoDB.

Phase 2 (infra/processing.py) adds the scheduled dispatcher and the processing worker.
Phase 3 (infra/agent.py) adds the agent the worker calls.
Phase 4 (infra/observability.py) adds the reconciler, dashboard, alarms and SNS topic.
"""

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

from infra.agent import ClaimAgent
from infra.config import POWERTOOLS_LAYER_ARN, EnvConfig
from infra.functions import function_log_group, python_function
from infra.observability import Observability
from infra.processing import INDEX_ATTRIBUTES, STATUS_INDEX, ProcessingPipeline


class IngestionStack(cdk.Stack):
    def __init__(
        self,
        scope: Construct,
        id_: str,
        *,
        config: EnvConfig,
        agent_package: Path,
        **kwargs: Any,
    ) -> None:
        super().__init__(scope, id_, **kwargs)
        self.config = config
        cdk.Tags.of(self).add("project", "aws-agentic-observability-lab")
        cdk.Tags.of(self).add("environment", config.env_name)

        bucket = self._bucket()
        queue, dlq, events_dlq = self._queues()
        table = self._table()
        audit_table = self._audit_table()
        self.powertools_layer = lambda_.LayerVersion.from_layer_version_arn(
            self, "PowertoolsLayer", POWERTOOLS_LAYER_ARN
        )
        log_group = function_log_group(
            self, "IngestionLogs", f"{config.prefix}-ingestion", config.log_retention_days
        )
        role = self._role(bucket, queue, table, audit_table, log_group)
        function = self._function(role, table, audit_table, log_group)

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
        agent = ClaimAgent(self, "Agent", config=config, bucket=bucket, package=agent_package)
        processing = ProcessingPipeline(
            self,
            "Processing",
            config=config,
            bucket=bucket,
            table=table,
            audit_table=audit_table,
            layer=self.powertools_layer,
            agent_runtime_arn=agent.runtime_arn,
        )

        observability = Observability(
            self,
            "Observability",
            config=config,
            table=table,
            bucket=bucket,
            layer=self.powertools_layer,
            ingestion=function,
            dispatcher=processing.dispatcher,
            worker=processing.worker,
            queues={"ingestion": queue, "processing": processing.queue},
            dead_letter_queues={
                "ingestion": dlq,
                "events": events_dlq,
                "processing": processing.dlq,
            },
            agent_runtime_arn=agent.runtime_arn,
        )

        for name, value in {
            "BucketName": bucket.bucket_name,
            "QueueUrl": queue.queue_url,
            "DlqUrl": dlq.queue_url,
            "EventsDlqUrl": events_dlq.queue_url,
            "TableName": table.table_name,
            "AuditTableName": audit_table.table_name,
            "FunctionName": function.function_name,
            "LogGroupName": log_group.log_group_name,
            "RuleName": rule.rule_name,
            **processing.outputs,
            **agent.outputs,
            **observability.outputs,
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
        table = dynamodb.Table(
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
        table.add_global_secondary_index(
            index_name=STATUS_INDEX,
            partition_key=dynamodb.Attribute(name="status", type=dynamodb.AttributeType.STRING),
            # Every Phase 1 job already has created_at, so no backfill is needed.
            sort_key=dynamodb.Attribute(name="created_at", type=dynamodb.AttributeType.STRING),
            projection_type=dynamodb.ProjectionType.INCLUDE,
            non_key_attributes=INDEX_ATTRIBUTES,
        )
        return table

    def _audit_table(self) -> dynamodb.Table:
        """One record per state change. No role may update or delete records; TTL removes them."""
        return dynamodb.Table(
            self,
            "AuditTable",
            table_name=f"{self.config.prefix}-job-history",
            partition_key=dynamodb.Attribute(name="job_id", type=dynamodb.AttributeType.STRING),
            sort_key=dynamodb.Attribute(name="sequence", type=dynamodb.AttributeType.NUMBER),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            encryption=dynamodb.TableEncryption.DEFAULT,
            point_in_time_recovery_specification=dynamodb.PointInTimeRecoverySpecification(
                point_in_time_recovery_enabled=True
            ),
            time_to_live_attribute="expires_at",
            removal_policy=cdk.RemovalPolicy.DESTROY,
        )

    def _role(
        self,
        bucket: s3.Bucket,
        queue: sqs.Queue,
        table: dynamodb.Table,
        audit_table: dynamodb.Table,
        log_group: logs.LogGroup,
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
            ("AddHistory", ["dynamodb:PutItem"], audit_table.table_arn),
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
        self,
        role: iam.Role,
        table: dynamodb.Table,
        audit_table: dynamodb.Table,
        log_group: logs.LogGroup,
    ) -> lambda_.Function:
        return python_function(
            self,
            "IngestionFunction",
            config=self.config,
            suffix="ingestion",
            description="Validates claim files and records one job per S3 object version",
            handler="ingestion.handler.handler",
            role=role,
            log_group=log_group,
            layer=self.powertools_layer,
            timeout_seconds=self.config.function_timeout_seconds,
            environment={
                "TABLE_NAME": table.table_name,
                "ENVIRONMENT": self.config.env_name,
                "AUDIT_TABLE_NAME": audit_table.table_name,
                "AUDIT_RETENTION_DAYS": str(self.config.audit_retention_days),
                "MAX_OBJECT_BYTES": str(self.config.max_object_bytes),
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
