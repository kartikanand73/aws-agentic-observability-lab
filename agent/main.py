"""The AgentCore Runtime application. `serve.py` starts it with tracing."""

import os
from decimal import Decimal
from functools import lru_cache
from typing import Any

import boto3
from bedrock_agentcore.runtime import BedrockAgentCoreApp, RequestContext
from claims_agent.agent import (
    DEFAULT_MODEL_ID,
    AgentRunError,
    Usage,
    analyze_claim_file,
    bedrock_model,
)
from opentelemetry import trace
from pydantic import ValidationError
from strands.models import Model

from shared import faults, metrics
from shared.agent_contract import AgentReply, AgentRequest
from shared.model_cost import estimate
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

    def fault(name: str) -> bool:
        return faults.active(name, request.source_key, request.attempt)

    def load() -> bytes:
        if fault(faults.TOOL_FAILURE):
            version = "version-that-does-not-exist"  # a real error from S3
        else:
            version = request.source_version_id
        response = get_s3().get_object(
            Bucket=request.source_bucket,
            Key=request.source_key,
            VersionId=version,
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
        attempt=request.attempt,
    ) as emit:

        def observe(event: str, **fields: Any) -> None:
            emit(event, **fields)
            if event == "tool_completed":
                count("ToolCalls", tool=fields["tool"])
                if not fields["succeeded"]:
                    count("ToolFailures", tool=fields["tool"])

        def count(name: str, **dimensions: str) -> None:
            metrics.record({name: 1}, correlation_id=request.correlation_id, **dimensions)

        usage = Usage()
        emit("agent_started", model_id=MODEL_ID)
        try:
            analysis = analyze_claim_file(
                load,
                get_model(),
                REVIEW_LIMIT,
                model_id=MODEL_ID,
                correlation_id=request.correlation_id,
                emit=observe,
                usage=usage,
            )
        except Exception as error:
            # Our own errors are static codes. For others, log the type only: a model or parsing
            # error can quote the claim or the answer.
            known = isinstance(error, AgentRunError)
            spent = _record_usage(usage, request.correlation_id)
            code = str(error) if known else type(error).__name__
            emit("agent_failed", level="error", error_code=code, **spent)
            return _failed(code if known else "agent_error", trace_id)
        spent = _record_usage(usage, request.correlation_id)
        if fault(faults.INVALID_RESPONSE):
            analysis.total_charge_amount += 1
        emit(
            "agent_completed",
            tools_used=analysis.tools_used,
            needs_investigation=analysis.needs_investigation,
            **spent,
        )
        reply = AgentReply(status="ok", analysis=analysis, trace_id=trace_id)
        return reply.model_dump(mode="json")


def _record_usage(usage: Usage, correlation_id: str) -> dict[str, Any]:
    """Runs for failed requests too: the model is paid for either way. Returns log fields."""
    cost = estimate(MODEL_ID, usage.input_tokens, usage.output_tokens)
    values: dict[str, float] = {
        "ModelCalls": usage.model_calls,
        "AgentInputTokens": usage.input_tokens,
        "AgentOutputTokens": usage.output_tokens,
    }
    if cost:
        values["EstimatedModelCost"] = float(cost.estimated_model_cost_usd)
    metrics.record(values, correlation_id=correlation_id)
    return {
        "model_calls": usage.model_calls,
        "input_tokens": usage.input_tokens,
        "output_tokens": usage.output_tokens,
        # None means there is no verified price for this model.
        "estimated_model_cost_usd": str(cost.estimated_model_cost_usd) if cost else None,
        "price_effective_date": cost.price_effective_date if cost else None,
    }


def _failed(code: str, trace_id: str | None) -> dict[str, Any]:
    return AgentReply(status="error", error_code=code, trace_id=trace_id).model_dump(mode="json")
