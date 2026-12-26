"""Finds unfinished jobs that are past their expected time, and reports them.

It only reads. The dispatcher and worker already recover jobs through leases, and a second
component changing the same jobs would compete with them. This one answers a different question:
is recovery actually happening?
"""

from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum

from aws_lambda_powertools import Logger

from shared import metrics
from shared.job_store import Job, JobStore
from shared.lifecycle import LEASED, JobStatus
from shared.structured_logging import log_context
from shared.tracing import record_span

UNFINISHED = (JobStatus.INGESTED, *LEASED)


class Condition(StrEnum):
    EXPIRED = "expired"  # the lease just ended; the next dispatcher run takes it over
    ABANDONED = "abandoned"  # recovery is overdue: something is wrong with the dispatcher
    RETRYING = "retrying"  # sending to SQS keeps failing; the dispatcher retries with delays
    UNRECOVERABLE = "unrecoverable"  # automatic recovery is used up or impossible


ACTIONS = {
    Condition.EXPIRED: "automatic",
    Condition.ABANDONED: "check_dispatcher",
    Condition.RETRYING: "automatic_until_attempts_end",
    Condition.UNRECOVERABLE: "replay_after_fix",
}


@dataclass(frozen=True)
class ReconcileSettings:
    ingested_wait_seconds: int
    recovery_grace_seconds: int
    max_recovery_attempts: int
    max_logged_jobs: int = 100


def classify(job: Job, now: datetime, settings: ReconcileSettings) -> Condition | None:
    """None means the job is within its expected time."""
    if job.status is JobStatus.INGESTED:
        waited = (now - job.created_at).total_seconds()
        if waited <= settings.ingested_wait_seconds:
            return None
        return Condition.RETRYING if job.dispatch_attempts else Condition.ABANDONED
    if job.lease_expires_at is None:
        # The dispatcher looks for expired leases, so it would never find this job.
        return Condition.UNRECOVERABLE
    overdue = int(now.timestamp()) - job.lease_expires_at
    if overdue < 0:
        return None
    if (
        job.status in (JobStatus.QUEUED, JobStatus.PROCESSING)
        and job.recovery_attempts >= settings.max_recovery_attempts
    ):
        return Condition.UNRECOVERABLE
    return Condition.ABANDONED if overdue > settings.recovery_grace_seconds else Condition.EXPIRED


class ReconcileService:
    def __init__(self, store: JobStore, settings: ReconcileSettings, logger: Logger) -> None:
        self._store = store
        self._settings = settings
        self._logger = logger

    def run(self, has_time: Callable[[], bool] = lambda: True) -> dict[str, int]:
        states: Counter[str] = Counter()
        stale: Counter[str] = Counter()
        now = self._store.now()
        for status in UNFINISHED:
            for job in self._store.find(status):
                if not has_time():
                    # Publish nothing: a partial count would look like an improvement.
                    self._logger.error("reconcile_incomplete", event="reconcile_incomplete")
                    raise TimeoutError("reconcile_incomplete")
                states[status.value] += 1
                condition = classify(job, now, self._settings)
                if condition is None:
                    continue
                stale[condition.value] += 1
                if stale.total() <= self._settings.max_logged_jobs:
                    self._report(job, condition, now)
        for status in UNFINISHED:
            metrics.record({"JobsInState": states[status.value]}, state=status.value)
        metrics.record({"StaleJobs": stale.total()})
        return {**{f"state_{k}": v for k, v in states.items()}, **stale, "stale": stale.total()}

    def _report(self, job: Job, condition: Condition, now: datetime) -> None:
        since = job.lease_expires_at or int(job.created_at.timestamp())
        with (
            log_context(
                self._logger,
                correlation_id=job.correlation_id,
                job_id=job.job_id,
                ingestion_trace_id=job.ingestion_trace_id,
            ) as emit,
            record_span("stale_job", correlation_id=job.correlation_id, condition=condition.value),
        ):
            emit(
                "stale_job_detected",
                level="warning",
                current_status=job.status.value,
                condition=condition.value,
                recovery=ACTIONS[condition],
                overdue_seconds=int(now.timestamp()) - since,
                recovery_attempts=job.recovery_attempts,
            )
