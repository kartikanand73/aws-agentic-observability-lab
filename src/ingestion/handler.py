"""SQS batch handler with partial batch responses."""

import os
from functools import lru_cache
from typing import Any

import boto3
from aws_lambda_powertools.utilities.batch import (
    BatchProcessor,
    EventType,
    process_partial_response,
)
from aws_lambda_powertools.utilities.data_classes.sqs_event import SQSRecord
from aws_lambda_powertools.utilities.typing import LambdaContext
from botocore.config import Config
from pydantic import ValidationError

from ingestion.repository import JobRepository
from ingestion.service import IngestionService
from shared import metrics
from shared.audit import audit_log_from_env
from shared.correlation import correlation_id_for_message, correlation_id_for_object
from shared.models import S3ObjectCreatedEvent, safe_errors
from shared.structured_logging import get_logger, log_context
from shared.tracing import current_context, current_trace_id, record_span, trace_handler

logger = get_logger()
# If every record fails, still return the failure list instead of raising.
processor = BatchProcessor(event_type=EventType.SQS, raise_on_entire_batch_failure=False)


class MalformedEventError(Exception):
    """The message is not a usable S3 Object Created event."""


@lru_cache(maxsize=1)
def get_service() -> IngestionService:
    config = Config(
        connect_timeout=2, read_timeout=3, retries={"mode": "standard", "total_max_attempts": 2}
    )
    table = boto3.resource("dynamodb", config=config).Table(os.environ["TABLE_NAME"])
    return IngestionService(
        boto3.client("s3", config=config),
        JobRepository(table, audit_log_from_env()),
        environment=os.environ["ENVIRONMENT"],
        max_object_bytes=int(os.environ["MAX_OBJECT_BYTES"]),
    )


def process_record(record: SQSRecord) -> None:
    message = {
        "sqs_message_id": record.message_id,
        "receive_count": int(record.attributes.approximate_receive_count or 1),
    }
    try:
        event = S3ObjectCreatedEvent.model_validate_json(record.body)
    except ValidationError as error:
        correlation_id = correlation_id_for_message(record.message_id)
        with (
            log_context(logger, correlation_id=correlation_id, **message) as emit,
            record_span("ingest_claim", correlation_id=correlation_id, outcome="MALFORMED"),
        ):
            emit("malformed_event", level="error", errors=safe_errors(error))
        # `from None` keeps the raw message body out of any traceback.
        raise MalformedEventError("invalid S3 event envelope") from None

    source = event.detail
    correlation_id = correlation_id_for_object(
        source.bucket.name, source.object.key, source.object.version_id
    )
    with (
        log_context(
            logger,
            correlation_id=correlation_id,
            job_id=correlation_id,
            source_key=source.object.key,
            source_version_id=source.object.version_id,
            event_id=event.id,
            ingestion_trace_id=current_trace_id(),
            **message,
        ) as emit,
        record_span("ingest_claim", correlation_id=correlation_id, job_id=correlation_id),
    ):
        emit("ingestion_started")
        try:
            outcome = get_service().ingest(
                event,
                correlation_id=correlation_id,
                message_id=record.message_id,
                trace_id=current_trace_id(),
                trace_context=current_context(),
            )
        except Exception:
            emit("ingestion_failed", level="exception")
            raise
        if not outcome.created:
            emit("duplicate_event")
            metrics.record({"DuplicateEvents": 1}, correlation_id=correlation_id)
            return
        result = "ClaimsRejected" if outcome.errors else "ClaimsIngested"
        metrics.record(
            {"ClaimsReceived": 1, result: 1, "IngestionLatency": outcome.latency_ms},
            correlation_id=correlation_id,
        )
        if outcome.errors:
            emit(
                "claim_rejected",
                level="warning",
                status=outcome.status.value,
                new_status=outcome.status.value,
                errors=outcome.errors,
            )
        else:
            emit(
                "claim_ingested",
                status=outcome.status.value,
                new_status=outcome.status.value,
                **({"replay_of": outcome.replay_of} if outcome.replay_of else {}),
            )


@logger.inject_lambda_context(clear_state=True)
@trace_handler
def handler(event: dict[str, Any], context: LambdaContext) -> dict[str, Any]:
    response = process_partial_response(
        event=event, record_handler=process_record, processor=processor, context=context
    )
    logger.info(
        "batch_completed",
        event="batch_completed",
        batch_size=len(event["Records"]),
        failed=len(response["batchItemFailures"]),
    )
    return dict(response)
