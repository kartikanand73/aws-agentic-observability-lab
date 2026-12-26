"""Moves waiting jobs onto the processing queue and recovers abandoned ones.

For each job: claim it, publish it, confirm it. A crash or error between any two steps leaves
a lease that expires, so a later run picks the job up again.
"""

import uuid
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from aws_lambda_powertools import Logger
from botocore.exceptions import BotoCoreError, ClientError

from shared import faults, metrics
from shared.job_store import Job, JobStore
from shared.lifecycle import LEASED, JobStatus
from shared.messages import ProcessingMessage
from shared.structured_logging import Emit, elapsed_ms, log_context
from shared.tracing import current_trace_id, record_span


@dataclass(frozen=True)
class DispatchSettings:
    dispatch_lease_seconds: int
    queued_lease_seconds: int
    max_recovery_attempts: int
    max_jobs_per_run: int


class DispatchService:
    def __init__(
        self,
        store: JobStore,
        sqs_client: Any,
        queue_url: str,
        settings: DispatchSettings,
        logger: Logger,
    ) -> None:
        self._store = store
        self._sqs = sqs_client
        self._queue_url = queue_url
        self._settings = settings
        self._logger = logger

    def run(self, has_time: Callable[[], bool] = lambda: True) -> Counter[str]:
        """Recover abandoned jobs first, then dispatch new ones. Returns outcome counts."""
        outcomes: Counter[str] = Counter()
        searches = [(status, True) for status in LEASED] + [(JobStatus.INGESTED, False)]
        for status, expired_only in searches:
            for job in self._store.find(status, expired_only=expired_only):
                if outcomes.total() >= self._settings.max_jobs_per_run or not has_time():
                    outcomes["stopped_early"] += 1
                    return outcomes
                outcomes[self._handle(job)] += 1
        return outcomes

    def _handle(self, job: Job) -> str:
        with (
            log_context(
                self._logger,
                correlation_id=job.correlation_id,
                job_id=job.job_id,
                ingestion_trace_id=job.ingestion_trace_id,
                retry_count=job.dispatch_attempts,
            ) as emit,
            record_span(
                "dispatch_job",
                correlation_id=job.correlation_id,
                job_id=job.job_id,
                ingestion_trace_id=job.ingestion_trace_id,
            ),
        ):
            emit("job_selected", previous_status=job.status.value)
            try:
                if self._is_exhausted(job):
                    return self._give_up(job, emit)
                return self._dispatch(job, emit)
            except Exception:
                # One bad job must not stop the rest; its lease (if any) will expire.
                emit("dispatch_failed", level="exception")
                return "failed"

    def _is_exhausted(self, job: Job) -> bool:
        return (
            job.status in (JobStatus.QUEUED, JobStatus.PROCESSING)
            and job.recovery_attempts >= self._settings.max_recovery_attempts
        )

    def _give_up(self, job: Job, emit: Emit) -> str:
        result = self._store.transition(
            job.job_id,
            JobStatus.FAILED,
            token=str(uuid.uuid4()),
            expired_sources=[job.status],
            values={
                "failure_code": "recovery_attempts_exhausted",
                "failed_at": self._store.now().isoformat(),
            },
        )
        if not result.applied:
            return self._claim_lost(result.previous, emit)
        emit(
            "job_failed",
            level="error",
            previous_status=job.status.value,
            new_status=JobStatus.FAILED.value,
            failure_code="recovery_attempts_exhausted",
        )
        metrics.record({"JobsFailed": 1}, correlation_id=job.correlation_id)
        return "exhausted"

    def _claim_lost(self, found: Job | None, emit: Emit) -> str:
        emit("dispatch_claim_lost", current_status=found.status.value if found else None)
        return "claim_lost"

    def _dispatch(self, job: Job, emit: Emit) -> str:
        recovering = job.status is not JobStatus.INGESTED
        token = str(uuid.uuid4())
        claimed_at = self._store.now()
        counts_as_recovery = job.status in (JobStatus.QUEUED, JobStatus.PROCESSING)
        with record_span("claim_job"):
            claim = self._store.transition(
                job.job_id,
                JobStatus.DISPATCHING,
                token=token,
                sources=() if recovering else [job.status],
                expired_sources=[job.status] if recovering else (),
                lease_seconds=self._settings.dispatch_lease_seconds,
                values={
                    "dispatch_claimed_at": claimed_at.isoformat(),
                    "dispatch_trace_id": current_trace_id(),
                },
                increment=["dispatch_attempts"]
                + (["recovery_attempts"] if counts_as_recovery else []),
            )
        if not claim.applied:
            return self._claim_lost(claim.previous, emit)
        emit(
            "lease_recovered" if recovering else "dispatch_claimed",
            level="warning" if recovering else "info",
            previous_status=job.status.value,
            new_status=JobStatus.DISPATCHING.value,
            scheduling_wait_ms=elapsed_ms(job.created_at, claimed_at),
        )
        if recovering:
            metrics.record({"JobsRecovered": 1}, correlation_id=job.correlation_id)
        elif job.dispatch_attempts == 0:
            metrics.record(
                {"SchedulingWaitTime": elapsed_ms(job.created_at, claimed_at)},
                correlation_id=job.correlation_id,
            )

        try:
            with record_span("publish_job"):
                message_id = self._publish(job)
        except (ClientError, BotoCoreError) as error:
            metrics.record({"PublishFailures": 1}, correlation_id=job.correlation_id)
            return self._publish_failed(job, token, error, emit)
        emit("job_published", sqs_message_id=message_id)
        metrics.record({"JobsDispatched": 1}, correlation_id=job.correlation_id)
        return self._confirm(job, token, message_id, emit)

    def _publish(self, job: Job) -> str:
        message = ProcessingMessage(
            job_id=job.job_id,
            correlation_id=job.correlation_id,
            ingestion_trace_id=job.ingestion_trace_id,
            dispatch_trace_id=current_trace_id(),
            source_bucket=job.source_bucket,
            source_key=job.source_key,
            source_version_id=job.source_version_id,
        )
        body = message.model_dump_json()
        if faults.active(faults.PUBLISH_FAILURE, job.source_key, job.dispatch_attempts + 1):
            body = ""  # SQS refuses an empty message, so this is a real error from AWS
        response = self._sqs.send_message(QueueUrl=self._queue_url, MessageBody=body)
        return str(response["MessageId"])

    def _publish_failed(self, job: Job, token: str, error: Exception, emit: Emit) -> str:
        code, refused = type(error).__name__, False
        if isinstance(error, ClientError):
            code = error.response["Error"]["Code"]
            status = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 500)
            refused = 400 <= status < 500
        if not refused:
            # A timeout or server error may hide a message that was accepted. Keep the claim:
            # the worker can process the message, or the lease expires and we try again.
            emit("publish_outcome_unknown", level="warning", error_code=code)
            return "publish_unknown"
        released = self._store.transition(
            job.job_id,
            JobStatus.INGESTED,
            token=token,
            sources=[JobStatus.DISPATCHING],
            owned=True,
        )
        emit(
            "publish_failed",
            level="error",
            error_code=code,
            released=released.applied,
            previous_status=JobStatus.DISPATCHING.value,
            new_status=JobStatus.INGESTED.value if released.applied else None,
        )
        return "publish_failed"

    def _confirm(self, job: Job, token: str, message_id: str, emit: Emit) -> str:
        """The message is already out, so nothing here may undo the dispatch."""
        try:
            with record_span("confirm_dispatch"):
                confirmed = self._store.transition(
                    job.job_id,
                    JobStatus.QUEUED,
                    token=token,
                    sources=[JobStatus.DISPATCHING],
                    owned=True,
                    lease_seconds=self._settings.queued_lease_seconds,
                    values={"queued_at": self._store.now().isoformat()},
                )
        except (ClientError, BotoCoreError) as error:
            # The job stays DISPATCHING, and the worker accepts that state.
            emit(
                "dispatch_confirm_failed",
                level="warning",
                sqs_message_id=message_id,
                error_code=type(error).__name__,
            )
            return "confirm_failed"
        if not confirmed.applied:
            found = confirmed.previous
            emit(
                "dispatch_confirm_superseded",
                sqs_message_id=message_id,
                current_status=found.status.value if found else None,
            )
            return "dispatched"
        emit(
            "job_queued",
            sqs_message_id=message_id,
            previous_status=JobStatus.DISPATCHING.value,
            new_status=JobStatus.QUEUED.value,
        )
        return "dispatched"
