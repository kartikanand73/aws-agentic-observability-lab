"""Turns one S3 event into at most one job."""

import hashlib
import re
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from pydantic import ValidationError

from ingestion.repository import JobRepository
from shared.lifecycle import JobStatus
from shared.models import Claim, S3ObjectCreatedEvent, safe_errors
from shared.structured_logging import elapsed_ms


@dataclass(frozen=True)
class Outcome:
    status: JobStatus
    created: bool
    errors: list[dict[str, str]]
    latency_ms: int = 0
    replay_of: str | None = None


# scripts/replay_job.py copies a failed claim here, so the new job points back to the old one.
_REPLAY_KEY = re.compile(r"^claims/incoming/replay/([0-9a-f-]{36})/")


def _utc_now() -> datetime:
    return datetime.now(UTC)


class IngestionService:
    def __init__(
        self,
        s3_client: Any,
        repository: JobRepository,
        *,
        environment: str,
        max_object_bytes: int,
        now: Callable[[], datetime] = _utc_now,
    ) -> None:
        self._s3 = s3_client
        self._repository = repository
        self._environment = environment
        self._max_object_bytes = max_object_bytes
        self._now = now

    def ingest(
        self,
        event: S3ObjectCreatedEvent,
        *,
        correlation_id: str,
        message_id: str,
        trace_id: str | None,
        trace_context: str | None = None,
    ) -> Outcome:
        obj = event.detail.object
        item: dict[str, Any] = {
            # Equal in Phase 1; separate so one correlation ID can span several jobs later.
            "job_id": correlation_id,
            "correlation_id": correlation_id,
            "environment": self._environment,
            "source_bucket": event.detail.bucket.name,
            "source_key": obj.key,
            "source_version_id": obj.version_id,
            "source_size_bytes": obj.size,
            "event_id": event.id,
            "event_time": event.time.isoformat(),
            "sqs_message_id": message_id,
            "created_at": self._now().isoformat(),
        }
        if trace_id:
            item["trace_id"] = trace_id
        if trace_context:
            item["trace_context"] = trace_context  # lets the dispatcher and worker link back
        replay = _REPLAY_KEY.match(obj.key)
        if replay:
            item["replay_of"] = replay[1]

        errors: list[dict[str, str]] = []
        if obj.size > self._max_object_bytes:
            errors = [{"field": "<document>", "code": "document_too_large"}]
        else:
            body = self._read(event)
            item["content_sha256"] = hashlib.sha256(body).hexdigest()
            try:
                claim = Claim.model_validate_json(body)
            except ValidationError as error:
                errors = safe_errors(error)
            else:
                item |= {
                    "claim_id": claim.claim_id,
                    "claim_type": claim.claim_type.value,
                    "schema_version": claim.schema_version,
                    "line_count": len(claim.lines),
                }

        status = JobStatus.REJECTED if errors else JobStatus.INGESTED
        item["status"] = status.value
        if errors:
            item["validation_errors"] = errors
        created = self._repository.create_if_absent(item)
        latency = max(0, elapsed_ms(event.time, self._now()))
        return Outcome(status, created, errors, latency, item.get("replay_of"))

    def _read(self, event: S3ObjectCreatedEvent) -> bytes:
        response = self._s3.get_object(
            Bucket=event.detail.bucket.name,
            Key=event.detail.object.key,
            VersionId=event.detail.object.version_id,
        )
        body: bytes = response["Body"].read()
        return body
