"""Runs every five minutes from EventBridge Scheduler."""

import os
from functools import lru_cache
from time import perf_counter
from typing import Any

import boto3
from aws_lambda_powertools.utilities.typing import LambdaContext
from botocore.config import Config

from dispatcher.service import DispatchService, DispatchSettings
from shared.audit import audit_log_from_env
from shared.job_store import JobStore
from shared.structured_logging import get_logger
from shared.tracing import tracer

logger = get_logger()
STOP_BEFORE_TIMEOUT_MS = 10_000


@lru_cache(maxsize=1)
def get_service() -> DispatchService:
    config = Config(
        connect_timeout=2, read_timeout=3, retries={"mode": "standard", "total_max_attempts": 2}
    )
    table = boto3.resource("dynamodb", config=config).Table(os.environ["TABLE_NAME"])
    return DispatchService(
        JobStore(table, os.environ["STATUS_INDEX_NAME"], audit=audit_log_from_env()),
        boto3.client("sqs", config=config),
        os.environ["PROCESSING_QUEUE_URL"],
        DispatchSettings(
            dispatch_lease_seconds=int(os.environ["DISPATCH_LEASE_SECONDS"]),
            queued_lease_seconds=int(os.environ["QUEUED_LEASE_SECONDS"]),
            max_recovery_attempts=int(os.environ["MAX_RECOVERY_ATTEMPTS"]),
            max_jobs_per_run=int(os.environ["MAX_JOBS_PER_RUN"]),
            max_dispatch_attempts=int(os.getenv("MAX_DISPATCH_ATTEMPTS", "8")),
            backoff_base_seconds=int(os.getenv("DISPATCH_BACKOFF_BASE_SECONDS", "300")),
            backoff_cap_seconds=int(os.getenv("DISPATCH_BACKOFF_CAP_SECONDS", "3600")),
        ),
        logger,
    )


@logger.inject_lambda_context(clear_state=True)
@tracer.capture_lambda_handler(capture_response=False, capture_error=False)
def handler(event: dict[str, Any], context: LambdaContext) -> dict[str, int]:
    started = perf_counter()

    def has_time() -> bool:
        return context.get_remaining_time_in_millis() > STOP_BEFORE_TIMEOUT_MS

    outcomes = get_service().run(has_time)
    logger.info(
        "dispatch_run_completed",
        event="dispatch_run_completed",
        duration_ms=round((perf_counter() - started) * 1000, 1),
        outcomes=dict(outcomes),
    )
    return dict(outcomes)
