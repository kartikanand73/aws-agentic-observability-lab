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

from dispatcher.publishing import Failure, backoff_seconds, classify
from shared import faults, metrics
from shared.job_store import Job, JobStore
from shared.lifecycle import LEASED, JobStatus
from shared.messages import ProcessingMessage
from shared.structured_logging import Emit, elapsed_ms, log_context
from shared.tracing import current_context, current_trace_id, link_to, record_span


@dataclass(frozen=True)
class DispatchSettings:
    dispatch_lease_seconds: int
    queued_lease_seconds: int
    max_recovery_attempts: int
    max_jobs_per_run: int
    max_dispatch_attempts: int = 8
    backoff_base_seconds: int = 300
    backoff_cap_seconds: int = 3600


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
                # Jobs waiting for a delayed retry must not use up the run's allowance.
                handled = outcomes.total() - outcomes["deferred"]
                if handled >= self._settings.max_jobs_per_run or not has_time():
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
                code = self._exhausted(job)
                if code:
                    return self._give_up(job, code, emit)
                return self._dispatch(job, emit)
            except Exception:
                # One bad job must not stop the rest; its lease (if any) will expire.
                emit("dispatch_failed", level="exception")
                return "failed"

    def _exhausted(self, job: Job) -> str | None:
        """The failure code if this job has used up its automatic attempts."""
        if job.status in (JobStatus.QUEUED, JobStatus.PROCESSING):
            if job.recovery_attempts >= self._settings.max_recovery_attempts:
                return "recovery_attempts_exhausted"
        elif (
            job.status is JobStatus.DISPATCHING
            and job.dispatch_attempts >= self._settings.max_dispatch_attempts
        ):
            return "dispatch_attempts_exhausted"
        return None

    def _give_up(self, job: Job, code: str, emit: Emit) -> str:
        result = self._store.transition(
            job.job_id,
            JobStatus.FAILED,
            token=str(uuid.uuid4()),
            expired_sources=[job.status],
            values={
                "failure_code": code,
                "failed_at": self._store.now().isoformat(),
            },
            reason=code,
        )
        if not result.applied:
            return self._claim_lost(result.previous, emit)
        emit(
            "job_failed",
            level="error",
            previous_status=job.status.value,
            new_status=JobStatus.FAILED.value,
            failure_code=code,
        )
        metrics.record({"JobsFailed": 1}, correlation_id=job.correlation_id)
        return "exhausted"

    def _claim_lost(self, found: Job | None, emit: Emit) -> str:
        if found and found.status is JobStatus.INGESTED and found.next_dispatch_at:
            emit(
                "dispatch_deferred",
                due_in_seconds=found.next_dispatch_at - int(self._store.now().timestamp()),
            )
            return "deferred"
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
                due_only=not recovering,
                outcome="recovered" if recovering else "claimed",
            )
        if not claim.applied or claim.previous is None:
            return self._claim_lost(claim.previous, emit)
        job = claim.previous  # the full record: the index holds only some fields
        link_to(job.ingestion_context, "ingested_by")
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
            ingestion_context=job.ingestion_context,
            dispatch_context=current_context(),
            source_bucket=job.source_bucket,
            source_key=job.source_key,
            source_version_id=job.source_version_id,
        )
        body, queue_url = message.model_dump_json(), self._queue_url
        attempt = job.dispatch_attempts + 1
        if faults.active(faults.PUBLISH_REJECTED, job.source_key, attempt):
            body = ""  # SQS never accepts an empty message. A real error from AWS
        if any(
            faults.active(name, job.source_key, attempt)
            for name in (faults.PUBLISH_FAILURE, faults.PUBLISH_OUTAGE)
        ):
            queue_url += "-does-not-exist"  # also a real error from AWS
        response = self._sqs.send_message(QueueUrl=queue_url, MessageBody=body)
        return str(response["MessageId"])

    def _publish_failed(
        self, job: Job, token: str, error: ClientError | BotoCoreError, emit: Emit
    ) -> str:
        kind, code = classify(error)
        attempt = job.dispatch_attempts + 1
        ids = {"correlation_id": job.correlation_id}
        metrics.record({"PublishFailures": 1}, **ids)
        metrics.record({"PublishFailuresByKind": 1}, kind=kind.value, **ids)
        delay = backoff_seconds(
            attempt, self._settings.backoff_base_seconds, self._settings.backoff_cap_seconds
        )
        last_error = {"kind": kind.value, "code": code, "attempt": attempt}

        if kind is Failure.AMBIGUOUS:
            # A timeout or server error may hide a message that was accepted. Keep the claim: the
            # worker can process the message, or the lease ends and we try again.
            emit("publish_outcome_unknown", level="warning", error_code=code, failure_kind=kind)
            self._hold(job, token, delay, last_error, emit)
            return "publish_unknown"

        final = kind is Failure.PERMANENT or attempt >= self._settings.max_dispatch_attempts
        failure_code = None
        if final:
            permanent = kind is Failure.PERMANENT
            failure_code = "publish_rejected" if permanent else "dispatch_attempts_exhausted"
        now = self._store.now()
        target = JobStatus.FAILED if final else JobStatus.INGESTED
        released = self._store.transition(
            job.job_id,
            target,
            token=token,
            sources=[JobStatus.DISPATCHING],
            owned=True,
            values={
                "last_dispatch_error": last_error,
                "failure_code": failure_code,
                "failed_at": now.isoformat() if final else None,
                "next_dispatch_at": None if final else int(now.timestamp()) + delay,
            },
            outcome="failed" if final else "publish_failed",
            reason=failure_code or f"{kind.value}:{code}",
        )
        emit(
            "publish_failed",
            level="error",
            error_code=code,
            failure_kind=kind.value,
            dispatch_attempt=attempt,
            retry_in_seconds=None if final else delay,
            released=released.applied,
            previous_status=JobStatus.DISPATCHING.value,
            new_status=target.value if released.applied else None,
        )
        if final and released.applied:
            emit(
                "job_failed",
                level="error",
                previous_status=JobStatus.DISPATCHING.value,
                new_status=JobStatus.FAILED.value,
                failure_code=failure_code,
            )
            metrics.record({"JobsFailed": 1}, **ids)
            return "exhausted"
        return "publish_failed"

    def _hold(
        self, job: Job, token: str, delay: int, last_error: dict[str, Any], emit: Emit
    ) -> None:
        """Keep the claim. The lease is the retry time, so an accepted message still works."""
        try:
            self._store.transition(
                job.job_id,
                JobStatus.DISPATCHING,
                token=token,
                sources=[JobStatus.DISPATCHING],
                owned=True,
                lease_seconds=max(delay, self._settings.dispatch_lease_seconds),
                values={"last_dispatch_error": last_error},
                outcome="publish_unknown",
                reason=f"{last_error['kind']}:{last_error['code']}",
            )
        except (ClientError, BotoCoreError):
            # The original lease still ends, so recovery does not depend on this write.
            emit("dispatch_hold_failed", level="warning")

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
