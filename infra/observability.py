"""Phase 4: the reconciler, SNS topic, alarms and dashboard.

Widget titles say where a number comes from: [AWS] is a metric the service publishes itself,
[App] is one our code publishes (src/shared/metric_catalog.py).
"""

from collections.abc import Mapping, Sequence

import aws_cdk as cdk
from aws_cdk import aws_budgets as budgets
from aws_cdk import aws_cloudwatch as cw
from aws_cdk import aws_cloudwatch_actions as actions
from aws_cdk import aws_dynamodb as dynamodb
from aws_cdk import aws_iam as iam
from aws_cdk import aws_lambda as lambda_
from aws_cdk import aws_s3 as s3
from aws_cdk import aws_sns as sns
from aws_cdk import aws_sqs as sqs
from constructs import Construct

from infra.config import PROJECT, EnvConfig
from infra.functions import function_with_role, run_on_schedule
from infra.processing import STATUS_INDEX
from shared.metric_catalog import CATALOG, NAMESPACE

MINUTE = cdk.Duration.minutes(1)
FIVE = cdk.Duration.minutes(5)
QUIET = cw.TreatMissingData.NOT_BREACHING  # no traffic is not a problem
SILENCE_IS_BAD = cw.TreatMissingData.BREACHING
TOOLS = ("read_claim", "analyze_claim", "check_policy_rules")
STATES = ("INGESTED", "DISPATCHING", "QUEUED", "PROCESSING")
DB_OPERATIONS = ("PutItem", "UpdateItem", "Query")


class Observability(Construct):
    def __init__(
        self,
        scope: Construct,
        id_: str,
        *,
        config: EnvConfig,
        table: dynamodb.Table,
        bucket: s3.Bucket,
        layer: lambda_.ILayerVersion,
        ingestion: lambda_.Function,
        dispatcher: lambda_.Function,
        worker: lambda_.Function,
        queues: Mapping[str, sqs.Queue],
        dead_letter_queues: Mapping[str, sqs.Queue],
        agent_runtime_arn: str,
    ) -> None:
        super().__init__(scope, id_)
        self._config = config
        self._table = table
        self._queues = queues
        self._dlqs = dead_letter_queues
        self._agent_arn = agent_runtime_arn
        reconciler = self._reconciler(table, bucket, layer)
        self._functions = {
            "ingestion": ingestion,
            "dispatcher": dispatcher,
            "processor": worker,
            "reconciler": reconciler,
        }
        self.topic = self._topic()
        self.alarms: list[cw.Alarm] = []
        if config.alarms_enabled:
            self._add_alarms()
            self._budget()
        dashboard = self._dashboard()
        self.outputs = {
            "AlertTopicArn": self.topic.topic_arn,
            "DashboardName": dashboard.dashboard_name,
            "ReconcilerFunctionName": reconciler.function_name,
        }

    # --- metrics ---

    def _app(
        self,
        name: str,
        service: str | None = None,
        *,
        stat: str = "Sum",
        period: cdk.Duration = FIVE,
        label: str | None = None,
        **extra: str,
    ) -> cw.Metric:
        """One metric from the catalog, for the service that publishes it."""
        entry = CATALOG[name]
        chosen = service or entry.services[0]
        if chosen not in entry.services:
            raise ValueError(f"{chosen} does not publish {name}")
        if {entry.extra} - {None} != set(extra):
            raise ValueError(f"{name} needs the dimension {entry.extra}")
        return cw.Metric(
            namespace=NAMESPACE,
            metric_name=name,
            dimensions_map={
                "environment": self._config.env_name,
                "service": f"{self._config.prefix}-{chosen}",
                **extra,
            },
            statistic=stat,
            period=period,
            label=label or name,
        )

    def _total(self, name: str, label: str, period: cdk.Duration = FIVE) -> cw.IMetric:
        """A metric added up over every service that publishes it."""
        services = CATALOG[name].services
        if len(services) == 1:
            return self._app(name, label=label, period=period)
        parts = {
            f"{name[0].lower()}{name[1:]}{i}": self._app(name, service, period=period)
            for i, service in enumerate(services)
        }
        return cw.MathExpression(
            expression=" + ".join(f"FILL({key}, 0)" for key in parts),
            using_metrics=parts,
            label=label,
            period=period,
        )

    def _agent(self, name: str, *, stat: str = "Sum", label: str | None = None) -> cw.Metric:
        """AgentCore's own metric for this runtime."""
        endpoint = f"{self._config.agent_name}::DEFAULT"
        return cw.Metric(
            namespace="AWS/Bedrock-AgentCore",
            metric_name=name,
            dimensions_map={
                "Resource": self._agent_arn,
                "Operation": "InvokeAgentRuntime",
                "Name": endpoint,
            },
            statistic=stat,
            period=FIVE,
            label=label or name,
        )

    def _db(self, name: str, **dimensions: str) -> cw.Metric:
        return cw.Metric(
            namespace="AWS/DynamoDB",
            metric_name=name,
            dimensions_map={"TableName": self._table.table_name, **dimensions},
            statistic="Sum",
            period=FIVE,
        )

    def _db_throttles(self) -> cw.IMetric:
        index = {"GlobalSecondaryIndexName": STATUS_INDEX}
        parts: dict[str, cw.IMetric] = {
            "tableReads": self._db("ReadThrottleEvents"),
            "tableWrites": self._db("WriteThrottleEvents"),
            "indexReads": self._db("ReadThrottleEvents", **index),
            "indexWrites": self._db("WriteThrottleEvents", **index),
        }
        return cw.MathExpression(
            expression=" + ".join(f"FILL({key}, 0)" for key in parts),
            using_metrics=parts,
            label="Throttled requests",
            period=FIVE,
        )

    # --- reconciler and topic ---

    def _reconciler(
        self, table: dynamodb.Table, bucket: s3.Bucket, layer: lambda_.ILayerVersion
    ) -> lambda_.Function:
        config = self._config
        function = function_with_role(
            self,
            "Reconciler",
            config=config,
            layer=layer,
            suffix="reconciler",
            description="Reports unfinished jobs that are past their expected time; changes none",
            handler="reconciler.handler.handler",
            timeout_seconds=config.reconciler_timeout_seconds,
            grants=[
                ("FindJobs", ["dynamodb:Query"], f"{table.table_arn}/index/{STATUS_INDEX}"),
                ("LookUpJobs", ["dynamodb:BatchGetItem"], table.table_arn),
                ("ListClaimVersions", ["s3:ListBucketVersions"], bucket.bucket_arn),
            ],
            environment={
                "TABLE_NAME": table.table_name,
                "ENVIRONMENT": config.env_name,
                "STATUS_INDEX_NAME": STATUS_INDEX,
                "BUCKET_NAME": bucket.bucket_name,
                "INCOMING_PREFIX": config.incoming_prefix,
                "INTAKE_GRACE_SECONDS": str(config.intake_grace_seconds),
                "INTAKE_LOOKBACK_HOURS": str(config.intake_lookback_hours),
                "INTAKE_MAX_VERSIONS": str(config.intake_max_versions),
                "INGESTED_WAIT_SECONDS": str(config.ingested_wait_seconds),
                "RECOVERY_GRACE_SECONDS": str(config.recovery_grace_seconds),
                "MAX_RECOVERY_ATTEMPTS": str(config.max_recovery_attempts),
            },
        )
        run_on_schedule(
            self,
            schedule_id="ReconcileSchedule",
            role_id="ReconcileSchedulerRole",
            sid="InvokeReconciler",
            name=f"{config.prefix}-reconcile",
            role_name=f"{config.prefix}-reconcile-scheduler-role",
            description="Starts the reconciler",
            function=function,
            minutes=config.schedule_minutes,
        )
        self._acknowledge(function, "L1", "Python 3.12 is a project requirement.")
        self._acknowledge(
            self.node.find_child("ReconcilerRole"),  # type: ignore[arg-type]
            "IAM5[Resource::*]",
            "X-Ray write actions have no resource-level scoping.",
        )
        return function

    def _acknowledge(self, construct: Construct, rule: str, reason: str) -> None:
        cdk.Validations.of(construct).acknowledge(
            cdk.Acknowledgment(id=f"AwsSolutions::AwsSolutions-{rule}", reason=reason)
        )

    def _topic(self) -> sns.Topic:
        topic = sns.Topic(
            self,
            "Alerts",
            topic_name=f"{self._config.prefix}-alerts",
            display_name=f"{self._config.prefix} alerts",
            enforce_ssl=True,
        )
        # enforce_ssl creates a policy, which replaces the default one, so CloudWatch needs an
        # explicit grant. Without it alarms change state but nobody is told.
        account = cdk.Stack.of(self).account
        topic.add_to_resource_policy(
            iam.PolicyStatement(
                sid="AllowAlarmsInThisAccount",
                principals=[iam.ServicePrincipal("cloudwatch.amazonaws.com")],
                actions=["sns:Publish"],
                resources=[topic.topic_arn],
                conditions={"StringEquals": {"aws:SourceAccount": account}},
            )
        )
        return topic

    def _budget(self) -> None:
        """Counts resources with this lab's project tag. Alerts only: it never stops anything."""
        self.topic.add_to_resource_policy(
            iam.PolicyStatement(
                sid="AllowBudgetsInThisAccount",
                principals=[iam.ServicePrincipal("budgets.amazonaws.com")],
                actions=["sns:Publish"],
                resources=[self.topic.topic_arn],
                conditions={"StringEquals": {"aws:SourceAccount": cdk.Stack.of(self).account}},
            )
        )
        budget = budgets.CfnBudget(
            self,
            "Budget",
            budget=budgets.CfnBudget.BudgetDataProperty(
                budget_name=f"{self._config.prefix}-monthly",
                budget_type="COST",
                time_unit="MONTHLY",
                budget_limit=budgets.CfnBudget.SpendProperty(
                    amount=self._config.monthly_budget_usd, unit="USD"
                ),
                cost_filters={"TagKeyValue": [f"user:project${PROJECT}"]},
            ),
            notifications_with_subscribers=[
                budgets.CfnBudget.NotificationWithSubscribersProperty(
                    notification=budgets.CfnBudget.NotificationProperty(
                        comparison_operator="GREATER_THAN",
                        notification_type=kind,
                        threshold=percent,
                        threshold_type="PERCENTAGE",
                    ),
                    subscribers=[
                        budgets.CfnBudget.SubscriberProperty(
                            address=self.topic.topic_arn, subscription_type="SNS"
                        )
                    ],
                )
                for percent, kind in ((50, "ACTUAL"), (80, "ACTUAL"), (100, "FORECASTED"))
            ],
        )
        # AWS sends a test message at creation, so its permission must exist first.
        policy = self.topic.node.find_child("Policy").node.default_child
        budget.add_resource_dependency(policy)  # type: ignore[arg-type]

    # --- alarms ---

    def _alarm(
        self,
        name: str,
        metric: cw.IMetric,
        threshold: float,
        meaning: str,
        *,
        periods: int = 1,
        missing: cw.TreatMissingData = QUIET,
        operator: cw.ComparisonOperator = (
            cw.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD
        ),
    ) -> None:
        alarm = cw.Alarm(
            self,
            f"Alarm-{name}",
            alarm_name=f"{self._config.prefix}-{name}",
            alarm_description=f"{meaning} See docs/runbook.md#{name}",
            metric=metric,
            threshold=threshold,
            evaluation_periods=periods,
            datapoints_to_alarm=periods,
            comparison_operator=operator,
            treat_missing_data=missing,
        )
        alarm.add_alarm_action(actions.SnsAction(self.topic))
        alarm.add_ok_action(actions.SnsAction(self.topic))
        self.alarms.append(alarm)

    def _add_alarms(self) -> None:
        limits = self._config.alarms
        for name, queue in self._dlqs.items():
            self._alarm(
                f"{name}-dlq-not-empty",
                queue.metric_approximate_number_of_messages_visible(
                    period=MINUTE, statistic="Maximum"
                ),
                1,
                f"The {name} dead-letter queue holds a message that needs a person.",
            )
        ages = {
            "ingestion": limits.ingestion_queue_age_seconds,
            "processing": limits.processing_queue_age_seconds,
        }
        for name, queue in self._queues.items():
            self._alarm(
                f"{name}-queue-age",
                queue.metric_approximate_age_of_oldest_message(period=FIVE, statistic="Maximum"),
                ages[name],
                f"The oldest message on the {name} queue has waited too long.",
            )
        for name, function in self._functions.items():
            self._alarm(
                f"{name}-errors",
                function.metric_errors(period=FIVE),
                limits.function_errors,
                f"The {name} function crashed, timed out or raised an error.",
            )
            self._alarm(
                f"{name}-throttles",
                function.metric_throttles(period=FIVE),
                limits.function_throttles,
                f"Lambda refused to start the {name} function.",
            )
        for name in ("dispatcher", "reconciler"):
            # FILL turns silence into zeros. Missing data alone reacts late: CloudWatch looks back
            # further than the evaluation periods, and old healthy points keep the alarm OK.
            runs = self._functions[name].metric_invocations(period=FIVE)
            self._alarm(
                f"{name}-not-running",
                cw.MathExpression(
                    expression="FILL(runs, 0)",
                    using_metrics={"runs": runs},
                    label="Runs",
                    period=FIVE,
                ),
                1,
                f"The {name} should run every five minutes and has not.",
                periods=limits.missing_run_periods,
                missing=SILENCE_IS_BAD,
                operator=cw.ComparisonOperator.LESS_THAN_THRESHOLD,
            )
        self._alarm(
            "agent-failures",
            self._app("AgentFailures"),
            limits.agent_failures,
            "An agent call failed or its answer was refused. SQS retries it.",
        )
        self._alarm(
            "agent-latency",
            self._app("AgentInvocationLatency", stat="p95"),
            limits.agent_latency_p95_ms,
            "The agent is slow (p95).",
        )
        self._alarm(
            "stale-jobs",
            self._app("StaleJobs", stat="Maximum"),
            limits.stale_jobs,
            "Jobs stayed stale for two checks, so automatic recovery is not keeping up.",
            # One check is normal: the next dispatcher run recovers the job.
            periods=2,
        )
        self._alarm(
            "jobs-failed",
            self._total("JobsFailed", "Failed jobs"),
            limits.jobs_failed,
            "A job ended FAILED. It will not retry; replay it once the cause is fixed.",
        )
        self._alarm(
            "publish-failures",
            self._app("PublishFailures"),
            1,
            "Sending jobs to SQS keeps failing. One failure is retried without an alarm.",
            periods=limits.publish_failure_periods,
        )
        self._alarm(
            "missing-ingestions",
            self._app("MissingIngestions", stat="Maximum"),
            limits.missing_ingestions,
            "An uploaded claim never became a job.",
        )
        self._alarm(
            "dynamodb-throttles",
            self._db_throttles(),
            limits.dynamodb_throttles,
            "DynamoDB throttled the jobs table or its index.",
        )
        self._alarm(
            "end-to-end-latency",
            self._app("EndToEndLatency", stat="p95"),
            limits.end_to_end_p95_ms,
            "Claims take too long from upload to result (p95).",
        )

    # --- dashboard ---

    def _dashboard(self) -> cw.Dashboard:
        dashboard = cw.Dashboard(
            self,
            "Dashboard",
            dashboard_name=f"{self._config.prefix}-operations",
            default_interval=cdk.Duration.hours(3),
            period_override=cw.PeriodOverride.AUTO,
        )
        dashboard.add_widgets(
            cw.TextWidget(
                markdown=(
                    f"# {self._config.prefix}: claims pipeline\n"
                    "**[AWS]** = published by the AWS service. **[App]** = published by our code, "
                    f"namespace `{NAMESPACE}`. Synthetic data only. To follow one claim, search "
                    "its correlation ID in Logs Insights (docs/runbook.md)."
                ),
                width=24,
                height=3,
            )
        )
        if self.alarms:
            dashboard.add_widgets(
                cw.AlarmStatusWidget(
                    title="System health: alarms", alarms=self.alarms, width=24, height=6
                )
            )
        for title, widgets in (
            ("Business operations", self._business()),
            ("Infrastructure", self._infrastructure()),
            ("AgentCore", self._agentcore()),
            ("Workflow reliability", self._reliability()),
        ):
            dashboard.add_widgets(cw.TextWidget(markdown=f"## {title}", width=24, height=1))
            for start in range(0, len(widgets), 3):
                dashboard.add_widgets(*widgets[start : start + 3])
        return dashboard

    def _graph(self, title: str, metrics: Sequence[cw.IMetric], unit: str = "") -> cw.GraphWidget:
        return cw.GraphWidget(
            title=title,
            left=list(metrics),
            left_y_axis=cw.YAxisProps(min=0, label=unit, show_units=False),
            width=8,
            height=6,
        )

    def _number(self, title: str, metrics: Sequence[cw.IMetric]) -> cw.SingleValueWidget:
        """Totals over the time range selected on the dashboard."""
        return cw.SingleValueWidget(
            title=title, metrics=list(metrics), width=8, height=4, set_period_to_time_range=True
        )

    def _latencies(self, name: str) -> list[cw.IMetric]:
        return [self._app(name, stat=s, label=s.upper()) for s in ("p50", "p95", "p99")]

    def _business(self) -> list[cw.IWidget]:
        failed = self._total("JobsFailed", "Failed")
        completion = cw.MathExpression(
            expression="IF(FILL(done, 0) + FILL(f0, 0) + FILL(f1, 0) > 0,"
            " 100 * FILL(done, 0) / (FILL(done, 0) + FILL(f0, 0) + FILL(f1, 0)))",
            using_metrics={
                "done": self._app("JobsCompleted"),
                "f0": self._app("JobsFailed", "processor"),
                "f1": self._app("JobsFailed", "dispatcher"),
            },
            label="Completion rate %",
            period=FIVE,
        )
        return [
            self._number(
                "[App] Claims in this time range",
                [
                    self._app("ClaimsReceived", label="Received"),
                    self._app("JobsCompleted", label="Completed"),
                    self._app("ClaimsRejected", label="Rejected"),
                    failed,
                ],
            ),
            self._number("[App] Completion rate (completed / finished jobs)", [completion]),
            cw.SingleValueWidget(
                title="[App] Pending jobs now",
                metrics=[self._pending()],
                width=8,
                height=4,
            ),
            self._graph(
                "[App] Claims over time",
                [
                    self._app("ClaimsReceived", label="Received"),
                    self._app("JobsCompleted", label="Completed"),
                    self._app("ClaimsRejected", label="Rejected"),
                    failed,
                ],
            ),
            self._graph("[App] End-to-end latency", self._latencies("EndToEndLatency"), "ms"),
            self._graph(
                "[App] Where the time goes (p50)",
                [
                    self._app(name, stat="p50")
                    for name in (
                        "IngestionLatency",
                        "SchedulingWaitTime",
                        "QueueWaitTime",
                        "WorkerProcessingLatency",
                    )
                ],
                "ms",
            ),
        ]

    def _pending(self) -> cw.IMetric:
        parts = {
            f"s{i}": self._app("JobsInState", stat="Maximum", state=state)
            for i, state in enumerate(STATES)
        }
        return cw.MathExpression(
            expression=" + ".join(parts), using_metrics=parts, label="Pending jobs", period=FIVE
        )

    def _infrastructure(self) -> list[cw.IWidget]:
        functions = self._functions.items()

        def each(stat: str) -> list[cw.IMetric]:
            method = {"invocations": "metric_invocations", "errors": "metric_errors",
                      "throttles": "metric_throttles"}[stat]  # fmt: skip
            return [getattr(f, method)(period=FIVE, label=n) for n, f in functions]

        return [
            self._graph("[AWS] Lambda invocations", each("invocations")),
            self._graph("[AWS] Lambda errors", each("errors")),
            self._graph("[AWS] Lambda throttles", each("throttles")),
            self._graph(
                "[AWS] Lambda duration (p95)",
                [f.metric_duration(period=FIVE, statistic="p95", label=n) for n, f in functions],
                "ms",
            ),
            self._graph(
                "[AWS] Queue depth",
                [
                    q.metric_approximate_number_of_messages_visible(
                        period=FIVE, statistic="Maximum", label=n
                    )
                    for n, q in self._queues.items()
                ],
            ),
            self._graph(
                "[AWS] Oldest message",
                [
                    q.metric_approximate_age_of_oldest_message(
                        period=FIVE, statistic="Maximum", label=n
                    )
                    for n, q in self._queues.items()
                ],
                "seconds",
            ),
            self._graph(
                "[AWS] Dead-letter queues",
                [
                    q.metric_approximate_number_of_messages_visible(
                        period=FIVE, statistic="Maximum", label=n
                    )
                    for n, q in self._dlqs.items()
                ],
            ),
            self._graph(
                "[AWS] DynamoDB throttles and server errors",
                [
                    self._db_throttles(),
                    *[
                        self._db("SystemErrors", Operation=o).with_(label=f"Errors: {o}")
                        for o in DB_OPERATIONS
                    ],
                ],
            ),  # fmt: skip
            self._graph(
                "[AWS] Scheduler (all schedules in the account's default group)",
                [
                    cw.Metric(
                        namespace="AWS/Scheduler",
                        metric_name=name,
                        dimensions_map={"ScheduleGroup": "default"},
                        statistic="Sum",
                        period=FIVE,
                    )
                    for name in (
                        "InvocationAttemptCount",
                        "TargetErrorCount",
                        "InvocationDroppedCount",
                    )
                ],
            ),
        ]

    def _agentcore(self) -> list[cw.IWidget]:
        error_rate = cw.MathExpression(
            expression="IF(calls > 0, 100 * failures / calls)",
            using_metrics={
                "calls": self._app("AgentInvocations"),
                "failures": self._app("AgentFailures"),
            },
            label="Failed or refused %",
            period=FIVE,
        )
        return [
            self._graph(
                "Agent invocations",
                [
                    self._app("AgentInvocations", label="[App] calls by the worker"),
                    self._agent("Invocations", label="[AWS] received by AgentCore"),
                ],
            ),
            self._graph(
                "Agent invocation latency",
                [
                    self._app("AgentInvocationLatency", stat="p50", label="[App] P50"),
                    self._app("AgentInvocationLatency", stat="p95", label="[App] P95"),
                    self._agent("Latency", stat="p95", label="[AWS] P95"),
                ],
                "ms",
            ),
            self._graph("[App] Agent error rate", [error_rate], "%"),
            self._graph(
                "[App] Unsupported numbers in summaries",
                [self._app("UnsupportedSummaryFigures", label="Numbers matching no fact")],
            ),
            self._graph(
                "[App] Model and tool calls",
                [
                    self._app("ModelCalls", label="Model calls"),
                    *[self._app("ToolCalls", tool=t, label=t) for t in TOOLS],
                ],
            ),
            self._number(
                "[App] Tokens in this time range",
                [
                    self._app("AgentInputTokens", label="Input"),
                    self._app("AgentOutputTokens", label="Output"),
                ],
            ),
            self._number(
                "[App] Estimated MODEL cost, USD (not total cost)",
                [self._app("EstimatedModelCost", label="Tokens x list price")],
            ),
            self._graph(
                "[AWS] AgentCore errors and throttles",
                [self._agent(n) for n in ("SystemErrors", "UserErrors", "Throttles")],
            ),
            self._graph(
                "[AWS] AgentCore runtime use (up to 60 minutes late)",
                [
                    cw.Metric(
                        namespace="AWS/Bedrock-AgentCore",
                        metric_name=name,
                        dimensions_map={
                            "Service": "AgentCore.Runtime",
                            "Resource": self._agent_arn,
                        },
                        statistic="Sum",
                        period=FIVE,
                    )
                    for name in ("CPUUsed-vCPUHours", "MemoryUsed-GBHours")
                ],
            ),
        ]

    def _reliability(self) -> list[cw.IWidget]:
        return [
            self._graph(
                "[App] Duplicates ignored",
                [
                    self._app("DuplicateEvents", label="Upload events"),
                    self._app("DuplicateProcessingAttempts", label="Processing attempts"),
                ],
            ),
            self._graph(
                "[App] Worker attempts by outcome",
                [
                    self._app("ProcessingAttempts", outcome=o, label=o)
                    for o in ("completed", "retry", "failed", "duplicate", "discarded")
                ],
            ),
            self._graph(
                "[App] Recovered jobs and send failures",
                [
                    self._total("JobsRecovered", "Recovered"),
                    self._app("PublishFailures", label="Failed sends"),
                    self._app("PublishFailuresByKind", kind="permanent", label="Refused for good"),
                ],
            ),
            self._graph(
                "[App] Stale jobs and missing uploads",
                [
                    self._app("StaleJobs", stat="Maximum", label="Stale jobs"),
                    self._app("MissingIngestions", stat="Maximum", label="Uploads with no job"),
                ],
            ),
            cw.GraphWidget(
                title="[App] Unfinished jobs by state",
                left=[self._app("JobsInState", stat="Maximum", state=s, label=s) for s in STATES],
                left_y_axis=cw.YAxisProps(min=0, show_units=False),
                stacked=True,
                width=8,
                height=6,
            ),
            self._number(
                "[App] Finished jobs in this time range",
                [
                    self._app("JobsCompleted", label="COMPLETED"),
                    self._total("JobsFailed", "FAILED"),
                    self._app("ClaimsRejected", label="REJECTED"),
                ],
            ),
        ]
