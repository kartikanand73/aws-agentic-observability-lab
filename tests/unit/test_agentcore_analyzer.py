"""The worker's side of the agent call, inside the real pipeline with a fake AgentCore."""

import hashlib
import io
import json
from decimal import Decimal

import pytest

from processing import handler as worker_module
from processing.agentcore import AgentCoreAnalyzer
from processing.analyzer import DeterministicAnalyzer
from shared.claim_rules import TOOL_RESULTS, percent, policy_rules, tool_evidence
from shared.models import Claim
from tests.unit import test_processing_pipeline as phase2

pipeline, logs = phase2.pipeline, phase2.logs
VALID, MAX_RECEIVES = phase2.VALID, phase2.MAX_RECEIVES
ARN = "arn:aws:bedrock-agentcore:us-east-1:123456789012:runtime/test"


class FakeAgentCore:
    """Answers correctly unless told otherwise, and counts its calls."""

    def __init__(self, pipeline, *, change=None, raw=None, error=None):
        self._pipeline, self._change, self._raw, self._error = pipeline, change or {}, raw, error
        self.calls = []

    def invoke_agent_runtime(self, **kwargs):
        self.calls.append(kwargs)
        if self._error:
            raise self._error
        request = json.loads(kwargs["payload"])
        body = self._pipeline.s3.get_object(
            Bucket=request["source_bucket"],
            Key=request["source_key"],
            VersionId=request["source_version_id"],
        )["Body"].read()
        claim = Claim.model_validate_json(body)
        limit = Decimal("5000.00")
        rules = policy_rules(claim, limit)
        flagged = not all(rule.passed for rule in rules)
        digest = hashlib.sha256(body).hexdigest()
        analysis = {
            "claim_id": claim.claim_id,
            "claim_type": claim.claim_type.value,
            "line_count": len(claim.lines),
            "total_charge_amount": str(claim.total_charge_amount),
            "review_limit": "5000.00",
            "percent_of_limit": str(percent(claim.total_charge_amount, limit)),
            "summary": "A short summary.",
            "policy_rules": [rule.model_dump() for rule in rules],
            "needs_investigation": flagged,
            "investigation_items": ["Check the failed rule."] if flagged else [],
            "tools_used": list(TOOL_RESULTS),
            "tool_evidence": [
                tool_evidence(name, claim, digest, limit).model_dump() for name in TOOL_RESULTS
            ],
            "model_id": "test-model",
            "input_tokens": 100,
            "output_tokens": 10,
        } | self._change
        reply = {"status": "ok", "analysis": analysis, "trace_id": phase2.WORKER_TRACE}
        text = self._raw if self._raw is not None else json.dumps(reply)
        return {"response": io.BytesIO(text.encode())}


def use_agent(pipeline, **behavior):
    agent = FakeAgentCore(pipeline, **behavior)
    checker = DeterministicAnalyzer(Decimal("5000.00"))
    pipeline.set_services(analyzer=AgentCoreAnalyzer(agent, ARN, checker))
    return agent


def test_agent_result_is_saved_with_the_job(pipeline, logs):
    [job_id] = pipeline.ingest(VALID)
    agent = use_agent(pipeline)
    pipeline.dispatch()
    assert pipeline.work() == []
    result = pipeline.job(job_id)["processing_result"]
    assert result["analyzer"] == "agentcore"
    assert result["total_charge_amount"] == Decimal("300.75")
    assert result["agent"]["summary"] == "A short summary."
    assert result["agent_trace_id"] == phase2.WORKER_TRACE
    [call] = agent.calls
    assert call["runtimeSessionId"] == job_id
    assert json.loads(call["payload"])["correlation_id"] == job_id
    [accepted] = logs.lines("agent_result_accepted")
    assert accepted["correlation_id"] == job_id and accepted["input_tokens"] == 100
    assert "A short summary." not in logs.text


def test_agent_receives_no_claim_content(pipeline):
    pipeline.ingest(VALID)
    agent = use_agent(pipeline)
    pipeline.dispatch()
    pipeline.work()
    assert set(json.loads(agent.calls[0]["payload"])) == {
        "job_id",
        "correlation_id",
        "source_bucket",
        "source_key",
        "source_version_id",
    }


def test_duplicate_message_does_not_pay_for_a_second_call(pipeline):
    pipeline.ingest(VALID)
    agent = use_agent(pipeline)
    pipeline.dispatch()
    messages = pipeline.receive()
    pipeline.work(messages)
    pipeline.work(messages)
    assert len(agent.calls) == 1


@pytest.mark.parametrize(
    "behavior",
    [
        {"change": {"total_charge_amount": "1.00"}},
        {"change": {"claim_id": "CLM-99999999"}},
        {"raw": json.dumps({"status": "error", "error_code": "tool_not_used:read_claim"})},
        {"raw": "SECRET not json"},
        {"error": TimeoutError("slow")},
    ],
)
def test_bad_agent_answers_are_retried_then_failed(pipeline, logs, behavior):
    [job_id] = pipeline.ingest(VALID)
    agent = use_agent(pipeline, **behavior)
    pipeline.dispatch()
    assert len(pipeline.work()) == 1
    assert pipeline.status(job_id) == "QUEUED"
    for _ in range(MAX_RECEIVES - 1):
        pipeline.work()
    assert pipeline.job(job_id)["failure_code"] == "receive_attempts_exhausted"
    assert "processing_result" not in pipeline.job(job_id)
    assert len(agent.calls) == MAX_RECEIVES
    assert "SECRET" not in logs.text


def test_recovers_when_the_agent_does(pipeline):
    [job_id] = pipeline.ingest(VALID)
    use_agent(pipeline, error=TimeoutError())
    pipeline.dispatch()
    pipeline.work()
    use_agent(pipeline)
    assert pipeline.work() == []
    assert pipeline.status(job_id) == "COMPLETED"


def test_switch_selects_the_agent(monkeypatch):
    monkeypatch.setenv("CLAIM_REVIEW_THRESHOLD", "5000.00")
    assert isinstance(worker_module.build_analyzer(), DeterministicAnalyzer)
    monkeypatch.setenv("ANALYZER", "agentcore")
    monkeypatch.setenv("AGENT_RUNTIME_ARN", ARN)
    monkeypatch.setenv("AGENT_TIMEOUT_SECONDS", "100")
    analyzer = worker_module.build_analyzer()
    assert isinstance(analyzer, AgentCoreAnalyzer)
    assert analyzer._client.meta.config.retries["total_max_attempts"] == 1
