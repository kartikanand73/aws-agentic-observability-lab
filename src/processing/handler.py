"""SQS worker with partial batch responses."""

import os
from datetime import UTC, datetime
from decimal import Decimal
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

from processing.agentcore import AgentCoreAnalyzer
from processing.analyzer import ClaimAnalyzer, DeterministicAnalyzer
from processing.service import Delivery, ProcessingService, WorkerSettings
from shared.audit import audit_log_from_env
from shared.correlation import correlation_id_for_message
from shared.job_store import JobStore
from shared.messages import ProcessingMessage
from shared.models import safe_errors
from shared.structured_logging import get_logger, log_context
from shared.tracing import trace_id_from_header, tracer

logger = get_logger()
processor = BatchProcessor(event_type=EventType.SQS, raise_on_entire_batch_failure=False)


class MalformedMessageError(Exception):
    """The message did not come from the dispatcher, or its format changed."""


def build_analyzer() -> ClaimAnalyzer:
    """The one place that chooses an implementation."""
    deterministic = DeterministicAnalyzer(Decimal(os.environ["CLAIM_REVIEW_THRESHOLD"]))
    if os.getenv("ANALYZER", "deterministic") != "agentcore":
        return deterministic
    config = Config(
        connect_timeout=5,
        read_timeout=int(os.environ["AGENT_TIMEOUT_SECONDS"]),
        # No SDK retry: a slow agent may still be working, and a second call is paid for twice.
        retries={"mode": "standard", "total_max_attempts": 1},
    )
    client = boto3.client("bedrock-agentcore", config=config)
    return AgentCoreAnalyzer(client, os.environ["AGENT_RUNTIME_ARN"], deterministic)


@lru_cache(maxsize=1)
def get_service() -> ProcessingService:
    config = Config(
        connect_timeout=2, read_timeout=3, retries={"mode": "standard", "total_max_attempts": 2}
    )
    table = boto3.resource("dynamodb", config=config).Table(os.environ["TABLE_NAME"])
    return ProcessingService(
        JobStore(table, audit=audit_log_from_env()),
        boto3.client("s3", config=config),
        build_analyzer(),
        WorkerSettings(
            processing_lease_seconds=int(os.environ["PROCESSING_LEASE_SECONDS"]),
            queued_lease_seconds=int(os.environ["QUEUED_LEASE_SECONDS"]),
            max_receive_count=int(os.environ["MAX_RECEIVE_COUNT"]),
        ),
        logger,
    )


def process_record(record: SQSRecord) -> None:
    attributes = record.attributes
    delivery = Delivery(
        message_id=record.message_id,
        receive_count=int(attributes.approximate_receive_count or 1),
        sent_at=datetime.fromtimestamp(int(attributes.sent_timestamp) / 1000, UTC),
        upstream_trace_id=trace_id_from_header(attributes.aws_trace_header),
    )
    try:
        message = ProcessingMessage.model_validate_json(record.body)
    except ValidationError as error:
        with log_context(
            logger,
            correlation_id=correlation_id_for_message(record.message_id),
            sqs_message_id=delivery.message_id,
            receive_count=delivery.receive_count,
        ) as emit:
            emit("malformed_message", level="error", errors=safe_errors(error))
        raise MalformedMessageError("invalid processing message") from None
    get_service().process(message, delivery)


@logger.inject_lambda_context(clear_state=True)
@tracer.capture_lambda_handler(capture_response=False, capture_error=False)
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
