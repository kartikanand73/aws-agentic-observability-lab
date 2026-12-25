"""The AgentCore Runtime application. `serve.py` starts it with tracing."""

import os
from decimal import Decimal
from functools import lru_cache
from typing import Any

import boto3
from bedrock_agentcore.runtime import BedrockAgentCoreApp, RequestContext
from claims_agent.agent import DEFAULT_MODEL_ID, AgentRunError, analyze_claim_file, bedrock_model
from opentelemetry import trace
from pydantic import ValidationError
from strands.models import Model

from shared.agent_contract import AgentReply, AgentRequest
from shared.structured_logging import get_logger, log_context

app = BedrockAgentCoreApp()
logger = get_logger()
MODEL_ID = os.getenv("MODEL_ID", DEFAULT_MODEL_ID)
REVIEW_LIMIT = Decimal(os.getenv("CLAIM_REVIEW_THRESHOLD", "5000.00"))


@lru_cache(maxsize=1)
def get_model() -> Model:
    return bedrock_model(MODEL_ID)


@lru_cache(maxsize=1)
def get_s3() -> Any:
    return boto3.client("s3")


def current_trace_id() -> str | None:
    """The active trace ID in X-Ray format, so it matches the Lambda functions' logs."""
    context = trace.get_current_span().get_span_context()
    if not context.is_valid:
        return None
    value = trace.format_trace_id(context.trace_id)
    return f"1-{value[:8]}-{value[8:]}"


@app.entrypoint
def invoke(payload: dict[str, Any], context: RequestContext) -> dict[str, Any]:
    trace_id = current_trace_id()
    try:
        request = AgentRequest.model_validate(payload)
    except ValidationError:
        logger.error("invalid_request", event="invalid_request", trace_id=trace_id)
        return _failed("invalid_request", trace_id)

    def load() -> bytes:
        response = get_s3().get_object(
            Bucket=request.source_bucket,
            Key=request.source_key,
            VersionId=request.source_version_id,
        )
        body: bytes = response["Body"].read()
        return body

    with log_context(
        logger,
        correlation_id=request.correlation_id,
        job_id=request.job_id,
        session_id=context.session_id,
        # Not xray_trace_id: Powertools fills that field from the Lambda environment only.
        trace_id=trace_id,
    ) as emit:
        emit("agent_started", model_id=MODEL_ID)
        try:
            analysis = analyze_claim_file(
                load,
                get_model(),
                REVIEW_LIMIT,
                model_id=MODEL_ID,
                correlation_id=request.correlation_id,
                emit=emit,
            )
        except AgentRunError as error:
            emit("agent_failed", level="error", error_code=str(error))
            return _failed(str(error), trace_id)
        except Exception as error:
            # The type only: a model or parsing error can quote the claim or the answer.
            emit("agent_failed", level="error", error_code=type(error).__name__)
            return _failed("agent_error", trace_id)
        emit(
            "agent_completed",
            tools_used=analysis.tools_used,
            needs_investigation=analysis.needs_investigation,
            input_tokens=analysis.input_tokens,
            output_tokens=analysis.output_tokens,
        )
        reply = AgentReply(status="ok", analysis=analysis, trace_id=trace_id)
        return reply.model_dump(mode="json")


def _failed(code: str, trace_id: str | None) -> dict[str, Any]:
    return AgentReply(status="error", error_code=code, trace_id=trace_id).model_dump(mode="json")
