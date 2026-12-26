"""The agent with a scripted model: real Strands loop, real tools, no network."""

import io
import json
from decimal import Decimal
from pathlib import Path

import boto3
import main as entrypoint
import pytest
import strands.telemetry.tracer as strands_tracer
from claims_agent.agent import SYSTEM_PROMPT, AgentRunError, analyze_claim_file
from claims_agent.tools import ClaimTools, claim_facts, policy_rules
from moto import mock_aws
from strands.models import Model

from shared.models import Claim

CLAIMS = Path(__file__).resolve().parents[2] / "data" / "claims"
LIMIT = Decimal("5000.00")
VISIT = "01-professional-office-visit.json"
HOSPITAL = "03-institutional-inpatient.json"
FINDINGS = {"summary": "A hospital stay.", "investigation_items": ["Check the room charge"]}
ALL_TOOLS = ["read_claim", "analyze_claim", "check_policy_rules"]


class ScriptedModel(Model):
    """Calls the given tools one per turn, then answers. Records everything it was shown."""

    def __init__(self, tools=ALL_TOOLS, findings=FINDINGS):
        self._steps = [(name, {}) for name in tools] + [("ModelFindings", findings)]
        self._turn = 0
        self.seen = ""
        self.tool_names = set()

    def update_config(self, **_):
        pass

    def get_config(self):
        return {}

    async def structured_output(self, *_args, **_kwargs):
        raise NotImplementedError
        yield

    async def stream(self, messages, tool_specs=None, system_prompt=None, **_):
        self.seen = json.dumps([messages, system_prompt])
        self.tool_names |= {spec["name"] for spec in tool_specs or []}
        name, arguments = self._steps[min(self._turn, len(self._steps) - 1)]
        self._turn += 1
        yield {"messageStart": {"role": "assistant"}}
        use = {"toolUse": {"name": name, "toolUseId": f"t{self._turn}"}}
        yield {"contentBlockStart": {"start": use}}
        yield {"contentBlockDelta": {"delta": {"toolUse": {"input": json.dumps(arguments)}}}}
        yield {"contentBlockStop": {}}
        yield {"messageStop": {"stopReason": "tool_use"}}
        usage = {"inputTokens": 100, "outputTokens": 10, "totalTokens": 110}
        yield {"metadata": {"usage": usage, "metrics": {"latencyMs": 1}}}


def claim_bytes(name=VISIT, **changes):
    return json.dumps(json.loads((CLAIMS / name).read_text(encoding="utf-8")) | changes).encode()


def priced(amount):
    line = {"line_number": 1, "procedure_code": "99213", "units": 1, "charge_amount": amount}
    return claim_bytes(lines=[line], total_charge_amount=amount)


def run(body=None, model=None):
    return analyze_claim_file(lambda: body or claim_bytes(), model or ScriptedModel(), LIMIT)


def failed_rules(body):
    rules = policy_rules(Claim.model_validate_json(body), LIMIT)
    return [rule.rule for rule in rules if not rule.passed]


# Tools


@pytest.mark.parametrize(
    ("name", "failures"),
    [
        (VISIT, []),
        ("02-professional-multi-line.json", []),
        (HOSPITAL, ["amount_within_review_limit"]),
        ("04-dental-cleaning.json", []),
        ("05-pharmacy-fill.json", []),
        ("06-zero-charge-preventive.json", ["amount_is_positive"]),
        ("07-unicode-provider-name.json", []),
    ],
)
def test_policy_rules_on_every_valid_sample(name, failures):
    assert failed_rules(claim_bytes(name)) == failures


@pytest.mark.parametrize(
    ("amount", "failures"),
    [
        ("4499.99", []),
        ("4500.00", ["amount_not_close_to_limit"]),
        ("5000.00", ["amount_not_close_to_limit"]),
        ("5000.01", ["amount_within_review_limit"]),
    ],
)
def test_policy_rule_boundaries(amount, failures):
    assert failed_rules(priced(amount)) == failures


def test_medical_claims_need_a_diagnosis():
    assert failed_rules(claim_bytes(diagnosis_codes=[])) == ["medical_claim_has_diagnosis"]


def test_facts_handle_a_zero_total():
    claim = Claim.model_validate_json(claim_bytes("06-zero-charge-preventive.json"))
    assert claim_facts(claim, LIMIT)["largest_line_percent_of_total"] == "0"


def test_facts_give_the_excess_in_dollars_only_when_over_the_limit():
    over = claim_facts(Claim.model_validate_json(claim_bytes(HOSPITAL)), LIMIT)
    assert over["dollars_over_review_limit"] == "16064.37"
    assert "percent_of_review_limit_used" not in over
    under = claim_facts(Claim.model_validate_json(claim_bytes()), LIMIT)
    assert under["percent_of_review_limit_used"] == "2.9"


def test_tools_need_the_claim_first():
    tools = ClaimTools(claim_bytes, LIMIT)
    assert "error" in tools.run("check_policy_rules")
    assert tools.used == []


# Agent


def test_hospital_claim_end_to_end():
    result = run(claim_bytes(HOSPITAL))
    assert result.total_charge_amount == Decimal("21064.37")
    assert (result.claim_type, result.line_count) == ("institutional", 3)
    assert result.percent_of_limit == Decimal("421.3")
    assert result.needs_investigation
    assert result.investigation_items == FINDINGS["investigation_items"]
    assert result.tools_used == ALL_TOOLS
    assert (result.input_tokens, result.output_tokens) == (400, 40)


def test_model_cannot_raise_an_alarm_when_every_rule_passed():
    result = run()
    assert (result.needs_investigation, result.investigation_items) == (False, [])


def test_model_cannot_hide_a_failed_rule():
    model = ScriptedModel(findings={"summary": "All fine.", "investigation_items": []})
    result = run(claim_bytes(HOSPITAL), model)
    assert result.needs_investigation
    assert result.investigation_items == ["The total charge must not exceed the review limit"]


def test_model_never_sees_private_details():
    model = ScriptedModel()
    run(model=model)
    claim = json.loads(claim_bytes())
    assert claim["lines"][0]["procedure_code"] in model.seen  # the claim did reach the model
    private = [claim["member_id"], claim["payer_id"], *claim["diagnosis_codes"]]
    for secret in [*private, *claim["provider"].values()]:
        assert secret not in model.seen
    assert model.tool_names >= set(ALL_TOOLS)


@pytest.mark.parametrize("skipped", ALL_TOOLS[1:])
def test_skipping_a_tool_is_an_error(skipped):
    tools = [name for name in ALL_TOOLS if name != skipped]
    with pytest.raises(AgentRunError, match=f"tool_not_used:{skipped}"):
        run(model=ScriptedModel(tools))


def test_endless_tool_use_is_stopped():
    with pytest.raises(AgentRunError, match="limit_turns"):
        run(model=ScriptedModel(["read_claim"] * 50))


@pytest.mark.parametrize(
    "body", [b"{", claim_bytes(extra="x"), claim_bytes(total_charge_amount="1.00")]
)
def test_invalid_claim_is_an_error(body):
    with pytest.raises(AgentRunError, match="invalid_claim"):
        run(body)


def test_unreadable_claim_is_an_error():
    def load():
        raise TimeoutError("secret detail")

    with pytest.raises(AgentRunError, match="claim_unavailable"):
        analyze_claim_file(load, ScriptedModel(), LIMIT)


def test_prompt_forbids_coverage_decisions():
    assert "You do not make coverage decisions" in SYSTEM_PROMPT


# Entry point

SECRETS = ("MBR-900003", "Example General Hospital", "K35.80", "21064.37", FINDINGS["summary"])


@pytest.fixture
def lab(monkeypatch):
    stream = io.StringIO()
    handler = entrypoint.logger.registered_handler
    previous = handler.setStream(stream)
    monkeypatch.setattr(entrypoint, "get_model", lambda: ScriptedModel())
    with mock_aws():
        entrypoint.get_s3.cache_clear()
        s3 = boto3.client("s3")
        s3.create_bucket(Bucket="claims")
        s3.put_bucket_versioning(Bucket="claims", VersioningConfiguration={"Status": "Enabled"})
        key = "claims/incoming/claim.json"
        version = s3.put_object(Bucket="claims", Key=key, Body=claim_bytes(HOSPITAL))["VersionId"]
        request = {
            "job_id": "job-1",
            "correlation_id": "corr-1",
            "source_bucket": "claims",
            "source_key": key,
            "source_version_id": version,
        }
        yield request, stream
    entrypoint.get_s3.cache_clear()
    handler.setStream(previous)


def call(request):
    return entrypoint.invoke(request, entrypoint.RequestContext(session_id="corr-1"))


def test_entrypoint_reads_the_exact_version_and_logs_the_correlation_id(lab):
    request, stream = lab
    response = call(request)
    assert response["status"] == "ok"
    json.dumps(response)  # must be plain JSON
    lines = [json.loads(line) for line in stream.getvalue().splitlines()]
    assert [line["event"] for line in lines] == [
        "agent_started",
        *["tool_completed"] * 3,
        "agent_completed",
    ]
    assert {line["correlation_id"] for line in lines} == {"corr-1"}
    for secret in SECRETS:
        assert secret not in stream.getvalue()


@pytest.mark.parametrize(
    ("change", "code"),
    [
        ({"source_key": "other/secret.json"}, "invalid_request"),
        ({"unexpected": 1}, "invalid_request"),
        ({"source_version_id": "missing"}, "claim_unavailable"),
    ],
)
def test_entrypoint_errors_are_codes(lab, change, code):
    request, _ = lab
    response = call(request | change)
    assert (response["status"], response["error_code"]) == ("error", code)


def test_model_failure_does_not_leak_its_message(lab, monkeypatch):
    class Broken(ScriptedModel):
        async def stream(self, *_args, **_kwargs):
            raise RuntimeError("LEAKED")
            yield

    request, stream = lab
    monkeypatch.setattr(entrypoint, "get_model", Broken)
    assert call(request)["error_code"] == "agent_error"
    assert "LEAKED" not in stream.getvalue()


def test_traces_are_redacted(lab, monkeypatch):
    from opentelemetry import trace
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

    # Strands reads the setting when its tracer is created, as serve.py arranges in AWS.
    monkeypatch.setenv("OTEL_SEMCONV_STABILITY_OPT_IN", "gen_ai_unredacted_attributes=")
    monkeypatch.setattr(strands_tracer, "_tracer_instance", None)
    exporter = InMemorySpanExporter()
    provider = trace.get_tracer_provider()
    if not isinstance(provider, TracerProvider):
        provider = TracerProvider()
        trace.set_tracer_provider(provider)
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    # AgentCore opens a span for each request; the agent works inside it.
    with trace.get_tracer("test").start_as_current_span("request"):
        call(lab[0])
    spans = exporter.get_finished_spans()
    text = "".join(span.to_json() for span in spans)
    lines = [json.loads(line) for line in lab[1].getvalue().splitlines()]
    assert all("trace_id" in line for line in lines)
    assert "corr-1" in text
    assert {"execute_tool read_claim", "execute_tool check_policy_rules"} <= {s.name for s in spans}
    for secret in SECRETS:
        assert secret not in text


# Phase 4: agent metrics, cost and injected faults


def metric_sums(text):
    totals = {}
    for line in text.splitlines():
        if line.startswith('{"_aws"'):
            entry = json.loads(line)
            for metric in entry["_aws"]["CloudWatchMetrics"][0]["Metrics"]:
                name = metric["Name"]
                key = f"{name}/{entry['tool']}" if "tool" in entry else name
                totals[key] = totals.get(key, 0) + sum(entry[name])
    return totals


def test_agent_publishes_calls_tokens_and_cost(lab, capsys, monkeypatch):
    monkeypatch.setattr(entrypoint, "MODEL_ID", "us.amazon.nova-2-lite-v1:0")
    response = call(lab[0])
    sums = metric_sums(capsys.readouterr().out)
    assert sums["ModelCalls"] == 4
    assert (sums["AgentInputTokens"], sums["AgentOutputTokens"]) == (400, 40)
    assert sums["EstimatedModelCost"] == pytest.approx(0.000242)
    assert {k: v for k, v in sums.items() if "/" in k} == {f"ToolCalls/{t}": 1 for t in ALL_TOOLS}
    assert response["analysis"]["cost"]["estimated_model_cost_usd"] == "0.000242"


def test_failed_run_still_reports_the_tokens_it_used(lab, capsys):
    request, stream = lab
    assert call(request | {"source_version_id": "missing"})["status"] == "error"
    sums = metric_sums(capsys.readouterr().out)
    assert sums["AgentInputTokens"] > 0
    assert sums["ToolFailures/read_claim"] >= 1
    assert "EstimatedModelCost" in sums
    [failed] = [json.loads(x) for x in stream.getvalue().splitlines() if '"agent_failed"' in x]
    assert failed["input_tokens"] == sums["AgentInputTokens"]


def test_agent_faults_need_the_switch(lab, monkeypatch):
    request, _ = lab
    s3 = entrypoint.get_s3()
    for name in ("tool-failure", "invalid-response"):
        key = f"claims/incoming/fault/{name}/claim.json"
        version = s3.put_object(Bucket="claims", Key=key, Body=claim_bytes(HOSPITAL))["VersionId"]
        change = {"source_key": key, "source_version_id": version}
        assert call(request | change)["analysis"]["total_charge_amount"] == "21064.37"
        monkeypatch.setenv("FAULT_INJECTION", "enabled")
        broken = call(request | change)
        if name == "tool-failure":
            assert broken["error_code"] == "claim_unavailable"
        else:
            assert broken["analysis"]["total_charge_amount"] == "21065.37"
        retried = call(request | change | {"attempt": 2})
        assert retried["analysis"]["total_charge_amount"] == "21064.37"
        monkeypatch.delenv("FAULT_INJECTION")
