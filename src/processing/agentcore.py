"""Asks the claims agent in AgentCore Runtime, and checks its answer before accepting it."""

import json
from dataclasses import replace
from time import perf_counter
from typing import Any

from pydantic import ValidationError

from processing.analyzer import AnalysisResult, DeterministicAnalyzer
from processing.verification import assess_text, find_problem
from shared import faults, metrics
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
        started = perf_counter()
        failed = True
        try:
            reply = self._checked_reply(claim, job, expected)
            failed = False
        finally:
            waited = round((perf_counter() - started) * 1000)
            metrics.record(
                {
                    "AgentInvocations": 1,
                    "AgentFailures": int(failed),
                    "AgentInvocationLatency": waited,
                },
                correlation_id=job.correlation_id,
            )
        return replace(
            expected,
            analyzer="agentcore",
            agent=reply.analysis,
            agent_trace_id=reply.trace_id,
            agent_invocation_ms=waited,
            verification=self._assess(claim, job, reply),
        )

    def _checked_reply(self, claim: Claim, job: Job, expected: AnalysisResult) -> AgentReply:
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
        problem = find_problem(claim, job.content_sha256, answer, expected.review_threshold)
        if problem:
            raise AgentError(problem)
        return reply

    def _assess(self, claim: Claim, job: Job, reply: AgentReply) -> dict[str, Any]:
        assert reply.analysis is not None  # noqa: S101 - checked by _checked_reply
        text = assess_text(claim, reply.analysis)
        if text.unsupported:
            metrics.record(
                {"UnsupportedSummaryFigures": text.unsupported}, correlation_id=job.correlation_id
            )
        return {
            # Guaranteed: recomputed by the worker, and refused if different.
            "facts": "verified",
            "policy_rules": "verified",
            "tool_execution": "verified",
            # Not guaranteed: the model wrote this text. Only its numbers are compared.
            "summary_figures": "unsupported" if text.unsupported else "consistent",
            "summary_figures_checked": text.checked,
            "summary_figures_unsupported": text.unsupported,
        }

    def _ask(self, job: Job) -> AgentReply:
        attempt = job.processing_attempts + 1
        request = AgentRequest(
            job_id=job.job_id,
            correlation_id=job.correlation_id,
            source_bucket=job.source_bucket,
            source_key=job.source_key,
            source_version_id=job.source_version_id,
            attempt=attempt,
        )
        broken = any(
            faults.active(name, job.source_key, attempt)
            for name in (faults.AGENT_FAILURE, faults.AGENT_OUTAGE)
        )
        endpoint = {"qualifier": "endpoint_that_does_not_exist"} if broken else {}
        with record_span("invoke_agent", correlation_id=job.correlation_id):
            # The tracing library adds the current trace header, so the agent continues this trace.
            response = self._client.invoke_agent_runtime(
                agentRuntimeArn=self._runtime_arn,
                runtimeSessionId=job.correlation_id,
                contentType="application/json",
                accept="application/json",
                payload=json.dumps(request.model_dump(exclude_defaults=True)).encode(),
                **endpoint,
            )
            body = response["response"].read()
        try:
            return AgentReply.model_validate_json(body)
        except ValidationError:
            # `from None`: the reply could quote the claim, so it must not reach a traceback.
            raise AgentError("invalid_agent_reply") from None
