"""Runs every five minutes from EventBridge Scheduler."""

import os
from datetime import UTC, datetime
from functools import lru_cache
from time import perf_counter
from typing import Any

import boto3
from aws_lambda_powertools.utilities.typing import LambdaContext
from botocore.config import Config

from reconciler.intake import IntakeChecker, IntakeSettings
from reconciler.service import ReconcileService, ReconcileSettings
from shared.job_store import JobStore
from shared.structured_logging import get_logger
from shared.tracing import tracer

logger = get_logger()
STOP_BEFORE_TIMEOUT_MS = 5_000


@lru_cache(maxsize=1)
def get_service() -> ReconcileService:
    config = Config(
        connect_timeout=2, read_timeout=3, retries={"mode": "standard", "total_max_attempts": 2}
    )
    table = boto3.resource("dynamodb", config=config).Table(os.environ["TABLE_NAME"])
    return ReconcileService(
        JobStore(table, os.environ["STATUS_INDEX_NAME"]),
        ReconcileSettings(
            ingested_wait_seconds=int(os.environ["INGESTED_WAIT_SECONDS"]),
            recovery_grace_seconds=int(os.environ["RECOVERY_GRACE_SECONDS"]),
            max_recovery_attempts=int(os.environ["MAX_RECOVERY_ATTEMPTS"]),
        ),
        logger,
    )


@lru_cache(maxsize=1)
def get_intake() -> IntakeChecker:
    config = Config(
        connect_timeout=2, read_timeout=5, retries={"mode": "standard", "total_max_attempts": 2}
    )
    return IntakeChecker(
        boto3.client("s3", config=config),
        boto3.resource("dynamodb", config=config).Table(os.environ["TABLE_NAME"]),
        os.environ["BUCKET_NAME"],
        os.environ["INCOMING_PREFIX"],
        IntakeSettings(
            grace_seconds=int(os.environ["INTAKE_GRACE_SECONDS"]),
            lookback_hours=int(os.environ["INTAKE_LOOKBACK_HOURS"]),
            max_versions=int(os.environ["INTAKE_MAX_VERSIONS"]),
        ),
        lambda: datetime.now(UTC),
        logger,
    )


@logger.inject_lambda_context(clear_state=True)
@tracer.capture_lambda_handler(capture_response=False, capture_error=False)
def handler(event: dict[str, Any], context: LambdaContext) -> dict[str, int]:
    started = perf_counter()

    def has_time() -> bool:
        return context.get_remaining_time_in_millis() > STOP_BEFORE_TIMEOUT_MS

    counts = get_service().run(has_time)
    # Second, so a slow file listing can't stop the stuck-job report.
    intake = get_intake().run(has_time)
    counts |= {"files_checked": intake.eligible, "missing_ingestions": len(intake.missing)}
    logger.info(
        "reconcile_run_completed",
        event="reconcile_run_completed",
        duration_ms=round((perf_counter() - started) * 1000, 1),
        counts=counts,
    )
    return counts
