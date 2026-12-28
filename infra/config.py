"""Environment configuration: every resource name derives from `prefix`."""

import re
from collections.abc import Callable
from dataclasses import dataclass, field, fields
from decimal import Decimal, InvalidOperation
from typing import Any

REGION = "us-east-1"
PROJECT = "aws-agentic-observability-lab"  # the tag that groups this lab's costs
POWERTOOLS_LAYER_ARN = (
    f"arn:aws:lambda:{REGION}:017000801446:layer:AWSLambdaPowertoolsPythonV3-python312-arm64:46"
)
# AWS Distro for OpenTelemetry (ADOT) Lambda layer, aws-opentelemetry-distro 0.24.0.
ADOT_LAYER_ARN = f"arn:aws:lambda:{REGION}:615299751070:layer:AWSOpenTelemetryDistroPython:35"
# ADOT records the ID of the temporary access key on AWS calls. Not the secret, but not needed.
REDACTED_ATTRIBUTE = "aws.auth.account.access_key"
FUNCTIONS = ("ingestion", "dispatcher", "processor", "reconciler")
# CloudWatch Logs accepts only specific retention values.
ALLOWED_RETENTION_DAYS = frozenset({1, 3, 5, 7, 14, 30, 60, 90, 120, 150, 180, 365})


@dataclass(frozen=True)
class AlarmSettings:
    """Thresholds. Override any of them under `alarms` in cdk.json."""

    ingestion_queue_age_seconds: int = 300
    # A normal retry waits 720 seconds for the visibility timeout, so this must be higher.
    processing_queue_age_seconds: int = 1800
    function_errors: int = 1
    function_throttles: int = 1
    agent_failures: int = 1
    agent_latency_p95_ms: int = 30_000
    stale_jobs: int = 1
    jobs_failed: int = 1
    dynamodb_throttles: int = 1
    end_to_end_p95_ms: int = 900_000
    publish_failure_periods: int = 3  # five-minute periods in a row with a failed send
    missing_ingestions: int = 1
    missing_run_periods: int = 3  # five-minute periods without a scheduled run

    def __post_init__(self) -> None:
        for item in fields(self):
            value = getattr(self, item.name)
            if type(value) is not int or value < 1:
                raise ValueError(f"alarms.{item.name} must be a whole number of 1 or more")


@dataclass(frozen=True)
class EnvConfig:
    env_name: str
    log_retention_days: int
    region: str = REGION
    incoming_prefix: str = "claims/incoming/"
    max_object_bytes: int = 1_048_576
    function_timeout_seconds: int = 15
    max_receive_count: int = 5
    batch_size: int = 10
    max_concurrency: int = 5

    # Phase 2: dispatcher
    schedule_minutes: int = 5
    dispatcher_timeout_seconds: int = 60
    dispatch_lease_seconds: int = 120
    queued_lease_seconds: int = 3600
    max_recovery_attempts: int = 3
    max_jobs_per_run: int = 200

    # Phase 2: processing worker
    worker_timeout_seconds: int = 20
    processing_lease_seconds: int = 45
    processing_batch_size: int = 5
    claim_review_threshold: Decimal = Decimal("5000.00")

    # Phase 3: agent
    analyzer: str = "deterministic"
    agent_timeout_seconds: int = 100
    agent_idle_seconds: int = 60
    agent_max_lifetime_seconds: int = 900

    # Phase 4: observability
    alarms: AlarmSettings = field(default_factory=AlarmSettings)
    reconciler_timeout_seconds: int = 60
    ingested_wait_seconds: int = 900  # three missed dispatcher runs
    recovery_grace_seconds: int = 600  # two missed dispatcher runs after a lease ends
    fault_injection: bool = False
    alarms_enabled: bool = True  # off removes all alarms and the budget alert

    # Phase 5: functions that use OpenTelemetry. The rest use the X-Ray SDK.
    otel_functions: tuple[str, ...] = FUNCTIONS

    # Phase 5: hardening
    max_dispatch_attempts: int = 8
    dispatch_backoff_base_seconds: int = 300
    dispatch_backoff_cap_seconds: int = 3600
    audit_retention_days: int = 30
    intake_grace_seconds: int = 900  # ingestion retries for up to 7.5 minutes
    intake_lookback_hours: int = 168
    intake_max_versions: int = 10_000
    monthly_budget_usd: int = 10  # sends alerts only; nothing stops at this amount

    def __post_init__(self) -> None:
        """Recovery is only safe if a lease outlives the work it protects."""
        if self.fault_injection and self.env_name != "dev":
            raise ValueError("fault injection is allowed in the dev environment only")
        if self.analyzer not in ("deterministic", "agentcore"):
            raise ValueError("analyzer must be deterministic or agentcore")
        if self.uses_agent and self.agent_timeout_seconds >= self.worker_timeout_seconds:
            raise ValueError("the worker must outlast the agent call")
        unknown = set(self.otel_functions) - set(FUNCTIONS)
        if unknown:
            raise ValueError(f"otel_functions has unknown names: {sorted(unknown)}")
        if self.max_dispatch_attempts <= self.max_recovery_attempts + 1:
            raise ValueError("dispatch attempts must leave room for every recovery")
        if self.intake_grace_seconds <= self.visibility_timeout_seconds * self.max_receive_count:
            raise ValueError("the missing-file check must wait for every ingestion retry")
        if self.dispatch_lease_seconds <= self.dispatcher_timeout_seconds:
            raise ValueError("dispatch lease must outlast the dispatcher timeout")
        if self.processing_lease_seconds <= self.worker_timeout_seconds:
            raise ValueError("processing lease must outlast the worker timeout")
        if self.processing_visibility_seconds <= self.processing_lease_seconds:
            raise ValueError("a redelivered message must find the previous lease expired")
        if self.queued_lease_seconds <= (
            self.processing_visibility_seconds * self.max_receive_count
        ):
            raise ValueError("queued lease must outlast every SQS retry")

    @property
    def fault_environment(self) -> dict[str, str]:
        """Absent unless switched on, so the normal deployment has no trace of it."""
        return {"FAULT_INJECTION": "enabled"} if self.fault_injection else {}

    @property
    def uses_agent(self) -> bool:
        return self.analyzer == "agentcore"

    @property
    def processing_visibility_seconds(self) -> int:
        return self.worker_timeout_seconds * 6

    @property
    def prefix(self) -> str:
        return f"ai-obs-{self.env_name}"

    @property
    def agent_name(self) -> str:
        """AgentCore names allow letters, digits and underscores only."""
        return f"{self.prefix}-claim-agent".replace("-", "_")

    @property
    def visibility_timeout_seconds(self) -> int:
        """AWS recommends at least six times the function timeout."""
        return self.function_timeout_seconds * 6


def load_config(get_context: Callable[[str], Any]) -> EnvConfig:
    env_name = str(get_context("env") or "dev")
    if not re.fullmatch(r"[a-z][a-z0-9]{1,9}", env_name):
        raise ValueError(f"env must be 2-10 lowercase letters or digits, got {env_name!r}")
    retention = int(get_context("log_retention_days") or 14)
    if retention not in ALLOWED_RETENTION_DAYS:
        raise ValueError(
            f"log_retention_days must be one of {sorted(ALLOWED_RETENTION_DAYS)}, got {retention}"
        )
    try:
        threshold = Decimal(str(get_context("claim_review_threshold") or "5000.00"))
    except InvalidOperation:
        raise ValueError("claim_review_threshold must be a number") from None
    if not threshold.is_finite() or threshold < 0:
        raise ValueError("claim_review_threshold must be zero or more")
    analyzer = str(get_context("analyzer") or "deterministic")
    # An agent call takes seconds, not milliseconds, so every limit around it grows together.
    # One claim per batch keeps a slow call from delaying others, and gives each claim its trace.
    agent_settings: dict[str, Any] = {
        "worker_timeout_seconds": 120,
        "processing_lease_seconds": 150,
        "queued_lease_seconds": 4500,
        "processing_batch_size": 1,
        "max_jobs_per_run": 50,
    }
    alarms = get_context("alarms") or {}
    if unknown := set(alarms) - {item.name for item in fields(AlarmSettings)}:
        raise ValueError(f"unknown alarm settings: {sorted(unknown)}")
    faults = str(get_context("fault_injection") or "false").lower()
    if faults not in ("true", "false"):
        raise ValueError("fault_injection must be true or false")
    switch = str(get_context("alarms_enabled") or "true").lower()
    if switch not in ("true", "false"):
        raise ValueError("alarms_enabled must be true or false")
    # A list in cdk.json, or comma-separated names on the command line. "none" means X-Ray only.
    chosen = get_context("otel_functions")
    if isinstance(chosen, str):
        chosen = [] if chosen == "none" else chosen.split(",")
    return EnvConfig(
        otel_functions=FUNCTIONS if chosen is None else tuple(chosen),
        env_name=env_name,
        log_retention_days=retention,
        claim_review_threshold=threshold,
        analyzer=analyzer,
        alarms=AlarmSettings(**alarms),
        fault_injection=faults == "true",
        alarms_enabled=switch == "true",
        **(agent_settings if analyzer == "agentcore" else {}),
    )
