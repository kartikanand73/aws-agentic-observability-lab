"""Environment configuration: every resource name derives from `prefix`."""

import re
from collections.abc import Callable
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Any

REGION = "us-east-1"
POWERTOOLS_LAYER_ARN = (
    f"arn:aws:lambda:{REGION}:017000801446:layer:AWSLambdaPowertoolsPythonV3-python312-arm64:46"
)
# CloudWatch Logs accepts only specific retention values.
ALLOWED_RETENTION_DAYS = frozenset({1, 3, 5, 7, 14, 30, 60, 90, 120, 150, 180, 365})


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

    def __post_init__(self) -> None:
        """Recovery is only safe if a lease outlives the work it protects."""
        if self.analyzer not in ("deterministic", "agentcore"):
            raise ValueError("analyzer must be deterministic or agentcore")
        if self.uses_agent and self.agent_timeout_seconds >= self.worker_timeout_seconds:
            raise ValueError("the worker must outlast the agent call")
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
    return EnvConfig(
        env_name=env_name,
        log_retention_days=retention,
        claim_review_threshold=threshold,
        analyzer=analyzer,
        **(agent_settings if analyzer == "agentcore" else {}),
    )
