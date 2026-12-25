"""Asks the claims agent in AgentCore Runtime, and checks its answer before accepting it."""

import json
from dataclasses import replace
from typing import Any

from pydantic import ValidationError

from processing.analyzer import AnalysisResult, DeterministicAnalyzer
from shared.agent_contract import AgentReply, AgentRequest
from shared.job_store import Job
from shared.models import Claim
from shared.tracing import record_span


class AgentError(Exception):
    """The agent failed or its answer was not acceptable. The message is a static code."""


class AgentCoreAnalyzer:
    def __init__(self, client: Any, runtime_arn: str, checker: DeterministicAnalyzer) -> None:
        self._client = client
        self._runtime_arn = runtime_arn
        self._checker = checker

    def analyze(self, claim: Claim, job: Job) -> AnalysisResult:
        expected = self._checker.analyze(claim, job)
        reply = self._ask(job)
        if reply.status != "ok" or reply.analysis is None:
            raise AgentError(reply.error_code or "agent_error")
        answer = reply.analysis
        agrees = (
            answer.claim_id == claim.claim_id
            and answer.claim_type == expected.claim_type
            and answer.line_count == expected.line_count
            and answer.total_charge_amount == expected.total_charge_amount
            and answer.review_limit == expected.review_threshold
        )
        if not agrees:
            raise AgentError("agent_result_mismatch")
        return replace(
            expected,
            analyzer="agentcore",
            agent=answer,
            agent_trace_id=reply.trace_id,
        )

    def _ask(self, job: Job) -> AgentReply:
        request = AgentRequest(
            job_id=job.job_id,
            correlation_id=job.correlation_id,
            source_bucket=job.source_bucket,
            source_key=job.source_key,
            source_version_id=job.source_version_id,
        )
        with record_span("invoke_agent", correlation_id=job.correlation_id):
            # Tracer adds the current trace header, so the agent continues this trace.
            response = self._client.invoke_agent_runtime(
                agentRuntimeArn=self._runtime_arn,
                runtimeSessionId=job.correlation_id,
                contentType="application/json",
                accept="application/json",
                payload=json.dumps(request.model_dump()).encode(),
            )
            body = response["response"].read()
        try:
            return AgentReply.model_validate_json(body)
        except ValidationError:
            # `from None`: the reply could quote the claim, so it must not reach a traceback.
            raise AgentError("invalid_agent_reply") from None
