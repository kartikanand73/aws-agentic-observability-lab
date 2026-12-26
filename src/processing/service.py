"""Processes one queued job under a lease and commits at most one result.

The jobs table is the source of truth and a message is only a hint that work may be waiting.
A message whose job is finished, or held by a live worker, can therefore be dropped safely.
"""

import hashlib
import os
import time
import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from aws_lambda_powertools import Logger
from pydantic import ValidationError

from processing.agentcore import AgentError
from processing.analyzer import AnalysisResult, ClaimAnalyzer
from shared import faults, metrics
from shared.job_store import Job, JobStore
from shared.lifecycle import JobStatus
from shared.messages import ProcessingMessage
from shared.models import Claim
from shared.structured_logging import Emit, elapsed_ms, log_context
from shared.tracing import current_trace_id, link_to, record_span


@dataclass(frozen=True)
class WorkerSettings:
    processing_lease_seconds: int
    queued_lease_seconds: int
    max_receive_count: int


@dataclass(frozen=True)
class Delivery:
    """What SQS knows about this delivery of the message."""

    message_id: str
    receive_count: int
    sent_at: datetime
    upstream_trace_id: str | None


class RetryableProcessingError(Exception):
    """SQS should redeliver this message, or dead-letter it after the last attempt."""


class PermanentClaimError(Exception):
    """Repeating the work cannot help. The message is always a static code."""


class ProcessingService:
    def __init__(
        self,
        store: JobStore,
        s3_client: Any,
        analyzer: ClaimAnalyzer,
        settings: WorkerSettings,
        logger: Logger,
    ) -> None:
        self._store = store
        self._s3 = s3_client
        self._analyzer = analyzer
        self._settings = settings
        self._logger = logger

    def process(self, message: ProcessingMessage, delivery: Delivery) -> None:
        """Return to acknowledge the message; raise to have SQS deliver it again."""
        with (
            log_context(
                self._logger,
                correlation_id=message.correlation_id,
                job_id=message.job_id,
                ingestion_trace_id=message.ingestion_trace_id,
                dispatch_trace_id=message.dispatch_trace_id,
                sqs_message_id=delivery.message_id,
                receive_count=delivery.receive_count,
            ) as emit,
            record_span(
                "process_job",
                correlation_id=message.correlation_id,
                job_id=message.job_id,
                ingestion_trace_id=message.ingestion_trace_id,
                dispatch_trace_id=message.dispatch_trace_id,
            ),
        ):
            # Separate traces on purpose: the work was not continuous. Links show the order.
            link_to(message.ingestion_context, "ingested_by")
            link_to(message.dispatch_context, "dispatched_by")
            started_at = self._store.now()
            token = str(uuid.uuid4())
            job = self._claim(message, delivery, token, started_at, emit)
            if job is None:
                return
            try:
                _inject_worker_fault(job, emit)
                result = self._analyze(job, emit)
                self._commit(job, token, result, started_at, emit)
            except PermanentClaimError as error:
                self._fail(job, token, str(error), emit)
            except Exception as error:
                self._retry_or_fail(job, token, delivery, error, emit)

    def _claim(
        self,
        message: ProcessingMessage,
        delivery: Delivery,
        token: str,
        started_at: datetime,
        emit: Emit,
    ) -> Job | None:
        try:
            with record_span("claim_job"):
                claim = self._store.transition(
                    message.job_id,
                    JobStatus.PROCESSING,
                    token=token,
                    # DISPATCHING: the message arrived before, or without, its confirmation.
                    sources=[JobStatus.QUEUED, JobStatus.DISPATCHING],
                    expired_sources=[JobStatus.PROCESSING],
                    lease_seconds=self._settings.processing_lease_seconds,
                    values={
                        "processing_started_at": started_at.isoformat(),
                        "processing_trace_id": current_trace_id(),
                        "processing_message_id": delivery.message_id,
                    },
                    increment=["processing_attempts"],
                    outcome="started",
                )
        except Exception:
            emit("processing_claim_failed", level="exception")
            raise RetryableProcessingError("could not claim the job") from None

        job = claim.previous
        if job is None:
            emit("job_not_found", level="error")
            raise RetryableProcessingError("job does not exist")
        if not claim.applied:
            emit("duplicate_delivery", current_status=job.status.value)
            self._count_attempt(job, "duplicate", {"DuplicateProcessingAttempts": 1})
            return None
        recovered = job.status is JobStatus.PROCESSING
        emit(
            "lease_recovered" if recovered else "processing_started",
            level="warning" if recovered else "info",
            previous_status=job.status.value,
            new_status=JobStatus.PROCESSING.value,
            processing_attempt=job.processing_attempts + 1,
            queue_wait_ms=elapsed_ms(delivery.sent_at, started_at),
            upstream_trace_id=delivery.upstream_trace_id,
        )
        if recovered:
            metrics.record({"JobsRecovered": 1}, correlation_id=job.correlation_id)
        if delivery.receive_count == 1:
            # Later deliveries include the visibility timeout, which is not queue time.
            metrics.record(
                {"QueueWaitTime": max(0, elapsed_ms(delivery.sent_at, started_at))},
                correlation_id=job.correlation_id,
            )
        return job

    def _count_attempt(self, job: Job, outcome: str, values: dict[str, float]) -> None:
        metrics.record(
            {"ProcessingAttempts": 1}, correlation_id=job.correlation_id, outcome=outcome
        )
        metrics.record(values, correlation_id=job.correlation_id)

    def _analyze(self, job: Job, emit: Emit) -> AnalysisResult:
        with record_span("load_claim"):
            response = self._s3.get_object(
                Bucket=job.source_bucket, Key=job.source_key, VersionId=job.source_version_id
            )
            body: bytes = response["Body"].read()
        if job.content_sha256 and hashlib.sha256(body).hexdigest() != job.content_sha256:
            raise PermanentClaimError("content_hash_mismatch")
        with record_span("analyze_claim"):
            try:
                claim = Claim.model_validate_json(body)
            except ValidationError:
                # `from None` keeps claim values out of tracebacks and traces.
                raise PermanentClaimError("claim_no_longer_valid") from None
            result = self._analyzer.analyze(claim, job)
        if result.agent:
            emit(
                "agent_result_accepted",
                agent_trace_id=result.agent_trace_id,
                model_id=result.agent.model_id,
                tools_used=result.agent.tools_used,
                needs_investigation=result.agent.needs_investigation,
                input_tokens=result.agent.input_tokens,
                output_tokens=result.agent.output_tokens,
                estimated_model_cost_usd=(
                    str(result.agent.cost.estimated_model_cost_usd) if result.agent.cost else None
                ),
                agent_invocation_ms=result.agent_invocation_ms,
                verification=result.verification,
            )
        return result

    def _commit(
        self, job: Job, token: str, result: AnalysisResult, started_at: datetime, emit: Emit
    ) -> None:
        completed_at = self._store.now()
        with record_span("save_result"):
            committed = self._store.transition(
                job.job_id,
                JobStatus.COMPLETED,
                token=token,
                sources=[JobStatus.PROCESSING],
                owned=True,
                values={
                    "processing_result": result.as_item(),
                    "completed_at": completed_at.isoformat(),
                },
            )
        if not committed.applied:
            found = committed.previous
            emit(
                "duplicate_result_discarded",
                level="warning",
                current_status=found.status.value if found else None,
            )
            self._count_attempt(job, "discarded", {"DuplicateProcessingAttempts": 1})
            return
        self._count_attempt(
            job,
            "completed",
            {
                "JobsCompleted": 1,
                "WorkerProcessingLatency": elapsed_ms(started_at, completed_at),
                "EndToEndLatency": max(0, elapsed_ms(job.event_time, completed_at)),
            },
        )
        emit(
            "job_completed",
            previous_status=JobStatus.PROCESSING.value,
            new_status=JobStatus.COMPLETED.value,
            analyzer=result.analyzer,
            exceeds_threshold=result.exceeds_threshold,
            processing_ms=elapsed_ms(started_at, completed_at),
            end_to_end_ms=elapsed_ms(job.event_time, completed_at),
        )

    def _fail(self, job: Job, token: str, code: str, emit: Emit) -> None:
        failed = self._store.transition(
            job.job_id,
            JobStatus.FAILED,
            token=token,
            sources=[JobStatus.PROCESSING],
            owned=True,
            values={"failure_code": code, "failed_at": self._store.now().isoformat()},
            reason=code,
        )
        if not failed.applied:
            emit("failure_not_recorded", level="warning", failure_code=code)
            return
        emit(
            "job_failed",
            level="error",
            previous_status=JobStatus.PROCESSING.value,
            new_status=JobStatus.FAILED.value,
            failure_code=code,
        )
        self._count_attempt(job, "failed", {"JobsFailed": 1})

    def _retry_or_fail(
        self, job: Job, token: str, delivery: Delivery, error: Exception, emit: Emit
    ) -> None:
        emit("processing_error", level="exception", error_code=static_code(error))
        try:
            if delivery.receive_count >= self._settings.max_receive_count:
                # SQS will dead-letter the message now, so the job must not look pending.
                self._fail(job, token, "receive_attempts_exhausted", emit)
            else:
                released = self._store.transition(
                    job.job_id,
                    JobStatus.QUEUED,
                    token=token,
                    sources=[JobStatus.PROCESSING],
                    owned=True,
                    lease_seconds=self._settings.queued_lease_seconds,
                    outcome="retry",
                    reason=static_code(error),
                )
                if released.applied:
                    emit(
                        "job_released_for_retry",
                        level="warning",
                        previous_status=JobStatus.PROCESSING.value,
                        new_status=JobStatus.QUEUED.value,
                    )
                    self._count_attempt(job, "retry", {})
        except Exception:
            # The lease expires on its own, so recovery does not depend on this write.
            emit("release_failed", level="exception")
        raise RetryableProcessingError(type(error).__name__) from None


def static_code(error: Exception) -> str:
    """A code that is safe to store: our own messages are static, others may quote a claim."""
    own = isinstance(error, (AgentError, RetryableProcessingError))
    return str(error) if own else type(error).__name__


def _inject_worker_fault(job: Job, emit: Emit) -> None:
    attempt = job.processing_attempts + 1
    if faults.active(faults.WORKER_TIMEOUT, job.source_key, attempt):
        emit("fault_injected", level="warning", fault=faults.WORKER_TIMEOUT)
        time.sleep(900)  # Lambda stops the function first
    if faults.active(faults.WORKER_CRASH, job.source_key, attempt):
        emit("fault_injected", level="warning", fault=faults.WORKER_CRASH)
        os._exit(1)
