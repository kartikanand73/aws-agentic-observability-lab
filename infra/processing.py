"""Phase 2: Scheduler -> dispatcher Lambda -> SQS -> processing worker Lambda -> DynamoDB."""

import aws_cdk as cdk
from aws_cdk import aws_dynamodb as dynamodb
from aws_cdk import aws_iam as iam
from aws_cdk import aws_lambda as lambda_
from aws_cdk import aws_s3 as s3
from aws_cdk import aws_scheduler as scheduler
from aws_cdk import aws_sqs as sqs
from constructs import Construct

from infra.config import EnvConfig
from infra.functions import function_log_group, python_function

STATUS_INDEX = "status-created-at-index"
# Everything shared.job_store.Job needs, so the dispatcher never reads the table itself.
INDEX_ATTRIBUTES = [
    "correlation_id",
    "source_bucket",
    "source_key",
    "source_version_id",
    "event_time",
    "trace_id",
    "content_sha256",
    "lease_token",
    "lease_expires_at",
    "dispatch_attempts",
    "processing_attempts",
    "recovery_attempts",
]

Grant = tuple[str, list[str], str]


class ProcessingPipeline(Construct):
    def __init__(
        self,
        scope: Construct,
        id_: str,
        *,
        config: EnvConfig,
        bucket: s3.Bucket,
        table: dynamodb.Table,
        layer: lambda_.ILayerVersion,
        agent_runtime_arn: str,
    ) -> None:
        super().__init__(scope, id_)
        self._config = config
        self._layer = layer
        self._common_environment = {
            "TABLE_NAME": table.table_name,
            "ENVIRONMENT": config.env_name,
            "QUEUED_LEASE_SECONDS": str(config.queued_lease_seconds),
        }
        queue, dlq = self._queues()

        dispatcher = self._function(
            "Dispatcher",
            suffix="dispatcher",
            description="Queues waiting jobs and recovers abandoned ones",
            handler="dispatcher.handler.handler",
            timeout_seconds=config.dispatcher_timeout_seconds,
            grants=[
                ("FindJobs", ["dynamodb:Query"], f"{table.table_arn}/index/{STATUS_INDEX}"),
                ("ChangeJobState", ["dynamodb:UpdateItem"], table.table_arn),
                ("PublishJobs", ["sqs:SendMessage"], queue.queue_arn),
            ],
            environment={
                "STATUS_INDEX_NAME": STATUS_INDEX,
                "PROCESSING_QUEUE_URL": queue.queue_url,
                "DISPATCH_LEASE_SECONDS": str(config.dispatch_lease_seconds),
                "MAX_RECOVERY_ATTEMPTS": str(config.max_recovery_attempts),
                "MAX_JOBS_PER_RUN": str(config.max_jobs_per_run),
            },
        )
        claims_arn = bucket.arn_for_objects(f"{config.incoming_prefix}*")
        worker_grants: list[Grant] = [
            ("ReadClaimVersions", ["s3:GetObjectVersion"], claims_arn),
            ("ChangeJobState", ["dynamodb:UpdateItem"], table.table_arn),
            (
                "ConsumeQueue",
                ["sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:GetQueueAttributes"],
                queue.queue_arn,
            ),
        ]
        worker_environment = {
            "PROCESSING_LEASE_SECONDS": str(config.processing_lease_seconds),
            "MAX_RECEIVE_COUNT": str(config.max_receive_count),
            "CLAIM_REVIEW_THRESHOLD": str(config.claim_review_threshold),
        }
        if config.uses_agent:
            invoke = ["bedrock-agentcore:InvokeAgentRuntime"]
            endpoint = f"{agent_runtime_arn}/runtime-endpoint/DEFAULT"
            worker_grants += [
                ("InvokeAgent", invoke, agent_runtime_arn),
                ("InvokeAgentEndpoint", invoke, endpoint),
            ]
            worker_environment |= {
                "ANALYZER": config.analyzer,
                "AGENT_RUNTIME_ARN": agent_runtime_arn,
                "AGENT_TIMEOUT_SECONDS": str(config.agent_timeout_seconds),
            }
        worker = self._function(
            "Processor",
            suffix="processor",
            description="Analyzes one claim per job and commits a single result",
            handler="processing.handler.handler",
            timeout_seconds=config.worker_timeout_seconds,
            grants=worker_grants,
            environment=worker_environment,
        )
        lambda_.EventSourceMapping(
            self,
            "ProcessorMapping",
            target=worker,
            event_source_arn=queue.queue_arn,
            batch_size=config.processing_batch_size,
            max_concurrency=config.max_concurrency,
            report_batch_item_failures=True,
        )
        schedule_name = self._schedule(dispatcher)
        self._acknowledge_findings(bucket, dispatcher, worker)

        self.outputs = {
            "ProcessingQueueUrl": queue.queue_url,
            "ProcessingDlqUrl": dlq.queue_url,
            "DispatcherFunctionName": dispatcher.function_name,
            "ProcessorFunctionName": worker.function_name,
            "ScheduleName": schedule_name,
        }

    def _queues(self) -> tuple[sqs.Queue, sqs.Queue]:
        prefix = self._config.prefix
        dlq = sqs.Queue(
            self,
            "ProcessingDlq",
            queue_name=f"{prefix}-processing-dlq",
            encryption=sqs.QueueEncryption.SQS_MANAGED,
            enforce_ssl=True,
            retention_period=cdk.Duration.days(14),
        )
        queue = sqs.Queue(
            self,
            "ProcessingQueue",
            queue_name=f"{prefix}-processing",
            encryption=sqs.QueueEncryption.SQS_MANAGED,
            enforce_ssl=True,
            visibility_timeout=cdk.Duration.seconds(self._config.processing_visibility_seconds),
            retention_period=cdk.Duration.days(4),
            dead_letter_queue=sqs.DeadLetterQueue(
                queue=dlq, max_receive_count=self._config.max_receive_count
            ),
        )
        return queue, dlq

    def _function(
        self,
        id_: str,
        *,
        suffix: str,
        description: str,
        handler: str,
        timeout_seconds: int,
        grants: list[Grant],
        environment: dict[str, str],
    ) -> lambda_.Function:
        name = f"{self._config.prefix}-{suffix}"
        log_group = function_log_group(self, f"{id_}Logs", name, self._config.log_retention_days)
        role = iam.Role(
            self,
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
            self,
            f"{id_}Function",
            name=name,
            description=description,
            handler=handler,
            role=role,
            log_group=log_group,
            layer=self._layer,
            timeout_seconds=timeout_seconds,
            environment={**self._common_environment, **environment},
        )

    def _schedule(self, dispatcher: lambda_.Function) -> str:
        name = f"{self._config.prefix}-dispatch"
        role = iam.Role(
            self,
            "SchedulerRole",
            role_name=f"{self._config.prefix}-scheduler-role",
            assumed_by=iam.ServicePrincipal(
                "scheduler.amazonaws.com",
                conditions={"StringEquals": {"aws:SourceAccount": cdk.Stack.of(self).account}},
            ),
        )
        role.add_to_policy(
            iam.PolicyStatement(
                sid="InvokeDispatcher",
                actions=["lambda:InvokeFunction"],
                resources=[dispatcher.function_arn],
            )
        )
        schedule = scheduler.CfnSchedule(
            self,
            "DispatchSchedule",
            name=name,
            description="Starts the dispatcher",
            schedule_expression=f"rate({self._config.schedule_minutes} minutes)",
            flexible_time_window=scheduler.CfnSchedule.FlexibleTimeWindowProperty(mode="OFF"),
            target=scheduler.CfnSchedule.TargetProperty(
                arn=dispatcher.function_arn,
                role_arn=role.role_arn,
                # A late start is pointless once the next one is due.
                retry_policy=scheduler.CfnSchedule.RetryPolicyProperty(
                    maximum_event_age_in_seconds=self._config.schedule_minutes * 60 - 60,
                    maximum_retry_attempts=2,
                ),
            ),
        )
        # Scheduler checks at creation that it may assume the role and use the permission.
        schedule.node.add_dependency(role)
        return name

    def _acknowledge_findings(
        self, bucket: s3.Bucket, dispatcher: lambda_.Function, worker: lambda_.Function
    ) -> None:
        """Accepted cdk-nag findings, each as narrow as possible. Anything new fails synth."""
        bucket_id = cdk.Stack.of(self).get_logical_id(bucket.node.default_child)  # type: ignore[arg-type]
        claims_path = f"<{bucket_id}.Arn>/{self._config.incoming_prefix}*"
        accepted: list[tuple[Construct, str, str]] = [
            (worker, "L1", "Python 3.12 is a project requirement."),
            (dispatcher, "L1", "Python 3.12 is a project requirement."),
        ]
        xray = "X-Ray write actions have no resource-level scoping."
        for role_id in ("DispatcherRole", "ProcessorRole"):
            accepted.append((self.node.find_child(role_id), "IAM5[Resource::*]", xray))  # type: ignore[arg-type]
        accepted.append(
            (
                self.node.find_child("ProcessorRole"),  # type: ignore[arg-type]
                f"IAM5[Resource::{claims_path}]",
                "Object keys vary; limited to one prefix.",
            )
        )
        for construct, rule, reason in accepted:
            cdk.Validations.of(construct).acknowledge(
                cdk.Acknowledgment(id=f"AwsSolutions::AwsSolutions-{rule}", reason=reason)
            )
