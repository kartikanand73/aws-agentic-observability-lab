"""Phase 4: metrics, cost, reconciliation, faults and replay, on the real pipeline code."""

import json
from decimal import Decimal

import boto3
import pytest

from infra.processing import STATUS_INDEX
from processing import handler as worker_module
from processing import service as worker_service
from reconciler.service import Condition, ReconcileService, ReconcileSettings
from scripts.replay_job import ReplayRefusedError, clear_dead_letter, replay
from shared import faults, metrics
from shared.job_store import JobStore
from shared.lifecycle import JobStatus
from shared.metric_catalog import CATALOG, NAMESPACE
from shared.model_cost import estimate, prices
from tests.unit import test_agentcore_analyzer as phase3
from tests.unit import test_processing_pipeline as phase2
from tests.unit.conftest import BUCKET, CLAIMS_DIR

pipeline, logs = phase2.pipeline, phase2.logs
VALID, INVALID = phase2.VALID, "08-invalid-missing-claim-id.json"
SETTINGS = ReconcileSettings(900, 600, 3)


class Recorded:
    """Reads the metric lines printed so far."""

    def __init__(self, capsys):
        self._capsys, self._lines = capsys, []

    @property
    def lines(self):
        out = self._capsys.readouterr().out
        self._lines += [json.loads(x) for x in out.splitlines() if x.startswith('{"_aws"')]
        return self._lines

    def sums(self):
        totals = {}
        for line in self.lines:
            [directive] = line["_aws"]["CloudWatchMetrics"]
            for metric in directive["Metrics"]:
                name = metric["Name"]
                key = name
                if CATALOG[name].extra:
                    key = f"{name}/{line[CATALOG[name].extra]}"
                totals[key] = totals.get(key, 0) + sum(line[name])
        return {k: v for k, v in totals.items() if not k.endswith(("Latency", "Time"))}


@pytest.fixture
def recorded(capsys):
    return Recorded(capsys)


# Metrics


def test_a_normal_job_counts_once(pipeline, recorded):
    pipeline.ingest(VALID, INVALID)
    pipeline.dispatch()
    pipeline.work()
    assert recorded.sums() == {
        "ClaimsReceived": 2,
        "ClaimsIngested": 1,
        "ClaimsRejected": 1,
        "JobsDispatched": 1,
        "ProcessingAttempts/completed": 1,
        "JobsCompleted": 1,
    }


def test_duplicates_count_as_attempts_not_outcomes(pipeline, recorded):
    pipeline.ingest(VALID)
    pipeline.dispatch()
    messages = pipeline.receive()
    pipeline.work(messages)
    pipeline.work(messages)
    sums = recorded.sums()
    assert sums["JobsCompleted"] == 1
    assert sums["DuplicateProcessingAttempts"] == 1
    assert sums["ProcessingAttempts/duplicate"] == 1


def test_late_result_is_not_a_second_completion(pipeline, recorded):
    """The slow worker finishes after another one already saved the result."""
    pipeline.ingest(VALID)
    pipeline.dispatch()
    [message] = pipeline.receive()

    class Slow(phase2.DeterministicAnalyzer):
        def analyze(self, claim, job):
            pipeline.clock.advance(60)
            pipeline.set_services()
            pipeline.work([message])
            return super().analyze(claim, job)

    pipeline.set_services(analyzer=Slow(Decimal("5000")))
    pipeline.work([message])
    sums = recorded.sums()
    assert sums["JobsCompleted"] == 1
    assert sums["ProcessingAttempts/discarded"] == 1
    assert sums["JobsRecovered"] == 1


def test_failed_agent_calls_count_and_retries_are_not_failed_jobs(pipeline, recorded):
    pipeline.ingest(VALID)
    phase3.use_agent(pipeline, change={"total_charge_amount": "1.00"})
    pipeline.dispatch()
    pipeline.work()
    sums = recorded.sums()
    assert (sums["AgentInvocations"], sums["AgentFailures"]) == (1, 1)
    assert sums["ProcessingAttempts/retry"] == 1
    assert "JobsFailed" not in sums


def test_exhausted_retries_count_one_failed_job(pipeline, recorded):
    pipeline.ingest(VALID)
    phase3.use_agent(pipeline, error=TimeoutError())
    pipeline.dispatch()
    for _ in range(phase2.MAX_RECEIVES):
        pipeline.work()
    sums = recorded.sums()
    assert sums["JobsFailed"] == 1
    assert sums["ProcessingAttempts/retry"] == phase2.MAX_RECEIVES - 1


def test_correlation_id_is_searchable_but_never_a_dimension(pipeline, recorded):
    [job_id] = pipeline.ingest(VALID)
    pipeline.dispatch()
    pipeline.work()
    allowed = {"environment", "service", "outcome", "state", "tool"}
    for line in recorded.lines:
        [directive] = line["_aws"]["CloudWatchMetrics"]
        assert directive["Namespace"] == NAMESPACE
        assert line["correlation_id"] == job_id
        assert set(directive["Dimensions"][0]) <= allowed


def test_units_come_from_the_catalog(recorded):
    metrics.record({"EndToEndLatency": 5, "JobsCompleted": 1})
    [line] = recorded.lines
    units = {m["Name"]: m["Unit"] for m in line["_aws"]["CloudWatchMetrics"][0]["Metrics"]}
    assert units == {"EndToEndLatency": "Milliseconds", "JobsCompleted": "Count"}


def test_unknown_metrics_and_dimensions_are_programming_errors():
    with pytest.raises(KeyError):
        metrics.record({"Typo": 1})
    with pytest.raises(ValueError, match="extra dimensions"):
        metrics.record({"JobsCompleted": 1}, outcome="completed")
    with pytest.raises(ValueError, match="extra dimensions"):
        metrics.record({"ProcessingAttempts": 1})


def test_a_metric_problem_never_fails_a_job(pipeline, monkeypatch):
    def broken(*_args, **_kwargs):
        raise OSError("stdout closed")

    monkeypatch.setattr(metrics, "EphemeralMetrics", broken)
    [job_id] = pipeline.ingest(VALID)
    pipeline.dispatch()
    assert pipeline.work() == []
    assert pipeline.status(job_id) == "COMPLETED"


def test_metric_lines_hold_no_claim_content(pipeline, recorded):
    pipeline.ingest(VALID)
    pipeline.dispatch()
    pipeline.work()
    claim = json.loads((CLAIMS_DIR / VALID).read_text(encoding="utf-8"))
    text = json.dumps(recorded.lines)
    for secret in (claim["member_id"], claim["provider"]["npi"], claim["claim_id"], "300.75"):
        assert secret not in text


# Cost


def test_model_cost_is_tokens_times_the_verified_price():
    cost = estimate("us.amazon.nova-2-lite-v1:0", 6278, 177)
    assert cost.estimated_model_cost_usd == Decimal("0.00255849")
    assert (cost.price_effective_date, cost.source_region) == ("2026-12-01", "us-east-1")
    assert "AWS Price List API" in cost.pricing_source


def test_a_model_without_a_price_has_no_cost():
    assert estimate("some-other-model", 1000, 1000) is None


def test_every_price_names_its_source_and_dates():
    for price in prices().values():
        assert {"pricing_source", "effective_date", "verified_on", "inference_profile"} <= set(
            price
        )


# Reconciler


@pytest.fixture
def reconcile(pipeline):
    def run():
        store = JobStore(pipeline.table, STATUS_INDEX, pipeline.clock)
        return ReconcileService(store, SETTINGS, worker_module.logger).run()

    return run


def test_healthy_jobs_are_not_stale(pipeline, reconcile, recorded):
    pipeline.ingest(VALID, INVALID)
    assert reconcile() == {"state_INGESTED": 1, "stale": 0}
    pipeline.dispatch()
    assert reconcile() == {"state_QUEUED": 1, "stale": 0}
    pipeline.work()
    assert reconcile() == {"stale": 0}
    assert recorded.sums()["StaleJobs"] == 0


def test_undispatched_job_becomes_stale(pipeline, reconcile):
    pipeline.ingest(VALID)
    pipeline.clock.advance(901)
    assert reconcile()["abandoned"] == 1


def start_and_abandon(pipeline):
    [job_id] = pipeline.ingest(VALID)
    pipeline.dispatch()
    pipeline.lose_messages()
    pipeline.store.transition(
        job_id,
        JobStatus.PROCESSING,
        token="t",  # noqa: S106
        sources=[JobStatus.QUEUED],
        lease_seconds=45,  # noqa: S106
    )
    return job_id


def test_expired_lease_is_first_automatic_then_abandoned(pipeline, reconcile, logs):
    job_id = start_and_abandon(pipeline)
    pipeline.clock.advance(46)
    assert reconcile()[Condition.EXPIRED] == 1
    pipeline.clock.advance(600)
    assert reconcile()[Condition.ABANDONED] == 1
    first, second = logs.lines("stale_job_detected")
    assert (first["recovery"], second["recovery"]) == ("automatic", "check_dispatcher")
    assert {first["correlation_id"], second["correlation_id"]} == {job_id}


def test_used_up_recovery_is_unrecoverable(pipeline, reconcile):
    job_id = start_and_abandon(pipeline)
    pipeline.table.update_item(
        Key={"job_id": job_id},
        UpdateExpression="SET recovery_attempts = :n",
        ExpressionAttributeValues={":n": 3},
    )
    pipeline.clock.advance(46)
    assert reconcile()[Condition.UNRECOVERABLE] == 1


def test_lease_without_an_end_is_unrecoverable(pipeline, reconcile):
    """The dispatcher's search can't match it, so nothing else would ever report it."""
    job_id = start_and_abandon(pipeline)
    pipeline.table.update_item(Key={"job_id": job_id}, UpdateExpression="REMOVE lease_expires_at")
    pipeline.clock.advance(9999)
    assert pipeline.dispatch() == {}
    assert reconcile()[Condition.UNRECOVERABLE] == 1


def test_reconciler_changes_nothing_and_the_dispatcher_still_recovers(pipeline, reconcile):
    job_id = start_and_abandon(pipeline)
    pipeline.clock.advance(9999)
    before = pipeline.job(job_id)
    reconcile()
    assert pipeline.job(job_id) == before
    assert pipeline.dispatch() == {"dispatched": 1}
    pipeline.work()
    assert pipeline.status(job_id) == "COMPLETED"
    assert reconcile() == {"stale": 0}


def test_partial_check_reports_no_number(pipeline, recorded):
    pipeline.ingest(VALID)
    recorded.lines  # noqa: B018 - discard what ingestion printed
    store = JobStore(pipeline.table, STATUS_INDEX, pipeline.clock)
    service = ReconcileService(store, SETTINGS, worker_module.logger)
    with pytest.raises(TimeoutError):
        service.run(lambda: False)
    assert "StaleJobs" not in recorded.sums()


# Fault injection


def test_faults_need_the_switch_the_folder_and_the_first_attempt(monkeypatch):
    key = "claims/incoming/fault/agent-failure/x.json"
    assert not faults.active(faults.AGENT_FAILURE, key, 1)
    monkeypatch.setenv("FAULT_INJECTION", "enabled")
    assert faults.active(faults.AGENT_FAILURE, key, 1)
    assert not faults.active(faults.AGENT_FAILURE, key, 2)
    assert not faults.active(faults.TOOL_FAILURE, key, 1)
    assert not faults.active(faults.AGENT_FAILURE, "claims/incoming/x.json", 1)
    assert faults.active(faults.AGENT_OUTAGE, "claims/incoming/fault/agent-outage/x.json", 5)


def ingest_fault(pipeline, name):
    folder = f"fault/{name}/{VALID}"
    body = (CLAIMS_DIR / VALID).read_bytes()
    original = phase2.CLAIMS_DIR

    class Files:
        def __truediv__(self, _):
            return self

        def read_bytes(self):
            return body

    pipeline.monkeypatch.setattr(phase2, "CLAIMS_DIR", Files())
    [job_id] = pipeline.ingest(folder)
    pipeline.monkeypatch.setattr(phase2, "CLAIMS_DIR", original)
    return job_id


def test_injected_publish_failure_recovers_on_the_next_run(pipeline, monkeypatch, recorded):
    monkeypatch.setenv("FAULT_INJECTION", "enabled")
    job_id = ingest_fault(pipeline, faults.PUBLISH_FAILURE)

    class RefusesEmpty:  # as SQS does; moto accepts an empty body
        def send_message(self, **kwargs):
            if not kwargs["MessageBody"]:
                raise phase2.sqs_error(400)
            return pipeline.sqs.send_message(**kwargs)

    pipeline.set_services(sqs=RefusesEmpty())
    assert pipeline.dispatch() == {"publish_failed": 1}
    assert pipeline.dispatch() == {"dispatched": 1}
    pipeline.work()
    assert pipeline.status(job_id) == "COMPLETED"
    assert recorded.sums()["PublishFailures"] == 1


def test_injected_agent_failure_uses_a_missing_endpoint_once(pipeline, monkeypatch):
    monkeypatch.setenv("FAULT_INJECTION", "enabled")
    ingest_fault(pipeline, faults.AGENT_FAILURE)

    class RealisticAgent(phase3.FakeAgentCore):
        def invoke_agent_runtime(self, **kwargs):
            if "qualifier" in kwargs:
                self.calls.append(kwargs)
                raise phase2.sqs_error(404)
            return super().invoke_agent_runtime(**kwargs)

    agent = RealisticAgent(pipeline)
    checker = phase2.DeterministicAnalyzer(Decimal("5000.00"))
    analyzer = phase3.AgentCoreAnalyzer(agent, phase3.ARN, checker)
    pipeline.set_services(analyzer=analyzer)
    pipeline.dispatch()
    assert len(pipeline.work()) == 1
    assert pipeline.work() == []
    assert ["qualifier" in call for call in agent.calls] == [True, False]
    assert json.loads(agent.calls[1]["payload"])["attempt"] == 2


def test_injected_worker_faults_hang_or_exit(pipeline, monkeypatch):
    monkeypatch.setenv("FAULT_INJECTION", "enabled")
    did = []
    monkeypatch.setattr(worker_service.time, "sleep", lambda s: did.append(("sleep", s)))
    monkeypatch.setattr(worker_service.os, "_exit", lambda c: did.append(("exit", c)))
    for name in (faults.WORKER_TIMEOUT, faults.WORKER_CRASH):
        ingest_fault(pipeline, name)
        pipeline.dispatch()
        pipeline.work()
    assert did == [("sleep", 900), ("exit", 1)]


# Replay


def fail_job(pipeline):
    [job_id] = pipeline.ingest(VALID)
    phase3.use_agent(pipeline, error=TimeoutError())
    pipeline.dispatch()
    for _ in range(phase2.MAX_RECEIVES + 1):
        pipeline.work()
    assert pipeline.status(job_id) == "FAILED"
    return job_id


def test_replay_creates_a_linked_job_and_keeps_the_failed_one(pipeline):
    failed = fail_job(pipeline)
    s3 = boto3.client("s3")
    new_id, key = replay(s3, pipeline.table, failed)
    assert key.startswith(f"claims/incoming/replay/{failed}/")
    head = s3.get_object(Bucket=BUCKET, Key=key)
    assert head["Body"].read() == (CLAIMS_DIR / VALID).read_bytes()

    # Deliver the upload event that S3 would send.
    event = {
        "id": "e",
        "detail-type": "Object Created",
        "source": "aws.s3",
        "time": pipeline.clock().isoformat(),
        "detail": {
            "bucket": {"name": BUCKET},
            "object": {
                "key": key,
                "size": head["ContentLength"],
                "version-id": head["VersionId"],
            },
        },
    }
    phase2.ingestion_module.handler(
        {"Records": [pipeline.record(json.dumps(event))]}, phase2.FakeContext()
    )
    assert pipeline.job(new_id)["replay_of"] == failed
    pipeline.set_services()
    pipeline.dispatch()
    pipeline.work()
    assert (pipeline.status(new_id), pipeline.status(failed)) == ("COMPLETED", "FAILED")


def test_replay_refuses_unfinished_unknown_and_repeated_requests(pipeline):
    s3 = boto3.client("s3")
    [waiting] = pipeline.ingest(VALID)
    with pytest.raises(ReplayRefusedError, match="INGESTED"):
        replay(s3, pipeline.table, waiting)
    with pytest.raises(ReplayRefusedError, match="no job"):
        replay(s3, pipeline.table, "missing")
    pipeline.dispatch()
    pipeline.lose_messages()
    pipeline.table.update_item(
        Key={"job_id": waiting},
        UpdateExpression="SET #s = :f",
        ExpressionAttributeNames={"#s": "status"},
        ExpressionAttributeValues={":f": "FAILED"},
    )
    replay(s3, pipeline.table, waiting)
    with pytest.raises(ReplayRefusedError, match="already replayed"):
        replay(s3, pipeline.table, waiting)


def test_clearing_the_dead_letter_queue_removes_only_that_job(pipeline):
    failed = fail_job(pipeline)
    pipeline.sqs.send_message(QueueUrl=pipeline.dlq, MessageBody=json.dumps({"job_id": "other"}))
    pipeline.sqs.send_message(QueueUrl=pipeline.dlq, MessageBody="not json")
    assert clear_dead_letter(pipeline.sqs, pipeline.dlq, failed, wait_seconds=0) == 1
    left = pipeline.sqs.get_queue_attributes(QueueUrl=pipeline.dlq, AttributeNames=["All"])
    # The other two are only hidden for 30 seconds.
    assert left["Attributes"]["ApproximateNumberOfMessagesNotVisible"] == "2"


def test_agent_reply_with_cost_is_saved(pipeline):
    cost = estimate("us.amazon.nova-2-lite-v1:0", 100, 10).model_dump(mode="json")
    [job_id] = pipeline.ingest(VALID)
    phase3.use_agent(pipeline, change={"cost": cost})
    pipeline.dispatch()
    pipeline.work()
    result = pipeline.job(job_id)["processing_result"]
    assert result["agent"]["cost"]["estimated_model_cost_usd"] == Decimal("0.0000605")
    assert result["agent"]["cost"]["price_effective_date"] == "2026-12-01"
    assert result["agent_invocation_ms"] >= 0
