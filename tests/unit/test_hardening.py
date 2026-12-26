"""Phase 5: retry limits, audit history, missing uploads and checks on the agent's answer."""

import json
from datetime import timedelta
from decimal import Decimal

import boto3
import pytest
from botocore.exceptions import EndpointConnectionError, ReadTimeoutError

from dispatcher.publishing import Failure, backoff_seconds, classify
from ingestion import handler as ingestion_module
from processing import handler as worker_module
from processing.verification import assess_text, find_problem
from reconciler.intake import IntakeChecker, IntakeSettings
from reconciler.service import Condition
from scripts.recover_missing import recover
from shared.agent_contract import ClaimAnalysis
from shared.audit import AuditLog
from shared.claim_rules import TOOL_RESULTS, percent, policy_rules, tool_evidence
from shared.job_store import JobStore, utc_now
from shared.models import Claim
from tests.unit import test_agentcore_analyzer as phase3
from tests.unit import test_observability as phase4
from tests.unit import test_processing_pipeline as phase2
from tests.unit.conftest import BUCKET, CLAIMS_DIR, FakeContext

pipeline, logs, reconcile = phase2.pipeline, phase2.logs, phase4.reconcile
recorded = phase4.recorded
VALID = phase2.VALID
LIMIT = Decimal("5000.00")


# Dispatcher retries


def client_error(code, status):
    error = phase2.sqs_error(status)
    error.response["Error"]["Code"] = code
    return error


@pytest.mark.parametrize(
    ("error", "kind"),
    [
        (client_error("RequestThrottled", 400), Failure.TRANSIENT),
        (EndpointConnectionError(endpoint_url="sqs"), Failure.TRANSIENT),
        (client_error("AccessDenied", 403), Failure.CONFIGURATION),
        (client_error("AWS.SimpleQueueService.NonExistentQueue", 400), Failure.CONFIGURATION),
        (client_error("InvalidMessageContents", 400), Failure.PERMANENT),
        (client_error("InternalError", 500), Failure.AMBIGUOUS),
        (ReadTimeoutError(endpoint_url="sqs"), Failure.AMBIGUOUS),
    ],
)
def test_each_failure_kind(error, kind):
    assert classify(error)[0] is kind


def test_backoff_grows_is_random_and_is_capped():
    assert backoff_seconds(1, 300, 3600) == 0
    for attempt, top in ((2, 300), (3, 600), (5, 2400), (6, 3600), (50, 3600)):
        delays = {backoff_seconds(attempt, 300, 3600) for _ in range(200)}
        assert top // 2 <= min(delays) and max(delays) <= top
        assert len(delays) > 20


def test_job_waits_for_its_retry_time(pipeline):
    [job_id] = pipeline.ingest(VALID)
    pipeline.set_services(sqs=phase2.FaultySqs(pipeline, client_error("AccessDenied", 403)))
    assert pipeline.dispatch() == {"publish_failed": 1}
    assert pipeline.dispatch() == {"publish_failed": 1}  # the first retry has no extra delay
    due = pipeline.job(job_id)["next_dispatch_at"]
    assert 150 <= int(due) - pipeline.clock().timestamp() <= 300

    pipeline.set_services()
    assert pipeline.dispatch() == {"deferred": 1}
    assert pipeline.job(job_id)["dispatch_attempts"] == 2  # waiting uses no attempt
    pipeline.clock.advance(300)
    assert pipeline.dispatch() == {"dispatched": 1}
    pipeline.work()
    assert pipeline.status(job_id) == "COMPLETED"


def test_attempts_end_in_failed(pipeline, recorded):
    [job_id] = pipeline.ingest(VALID)
    pipeline.set_services(sqs=phase2.FaultySqs(pipeline, client_error("AccessDenied", 403)))
    for _ in range(8):
        pipeline.dispatch()
        pipeline.clock.advance(3600)
    job = pipeline.job(job_id)
    assert (job["status"], job["failure_code"]) == ("FAILED", "dispatch_attempts_exhausted")
    assert job["dispatch_attempts"] == 8
    assert job["last_dispatch_error"]["code"] == "AccessDenied"
    assert pipeline.dispatch() == {}
    sums = recorded.sums()
    assert (sums["PublishFailures"], sums["JobsFailed"]) == (8, 1)
    assert sums["PublishFailuresByKind/configuration"] == 8


def test_permanent_refusal_fails_at_once(pipeline):
    [job_id] = pipeline.ingest(VALID)
    error = client_error("InvalidMessageContents", 400)
    pipeline.set_services(sqs=phase2.FaultySqs(pipeline, error))
    assert pipeline.dispatch() == {"exhausted": 1}
    assert pipeline.job(job_id)["failure_code"] == "publish_rejected"


def test_unclear_sends_also_use_up_the_budget(pipeline):
    [job_id] = pipeline.ingest(VALID)
    error = ReadTimeoutError(endpoint_url="sqs")
    pipeline.set_services(sqs=phase2.FaultySqs(pipeline, error))
    for _ in range(9):
        pipeline.dispatch()
        pipeline.clock.advance(3601)
    job = pipeline.job(job_id)
    assert (job["status"], job["failure_code"]) == ("FAILED", "dispatch_attempts_exhausted")
    assert job["dispatch_attempts"] == 8


def test_waiting_jobs_do_not_block_new_ones(pipeline):
    pipeline.ingest(VALID)
    pipeline.set_services(sqs=phase2.FaultySqs(pipeline, client_error("AccessDenied", 403)))
    pipeline.dispatch()
    pipeline.dispatch()
    pipeline.set_services()
    pipeline.ingest("01-professional-office-visit.json")
    assert pipeline.dispatch() == {"deferred": 1, "dispatched": 1}


def test_job_in_backoff_is_reported_as_retrying(pipeline, reconcile):
    pipeline.ingest(VALID)
    pipeline.set_services(sqs=phase2.FaultySqs(pipeline, client_error("AccessDenied", 403)))
    pipeline.dispatch()
    pipeline.clock.advance(901)
    assert reconcile()[Condition.RETRYING] == 1


# Audit history: atomicity. test_audit_history.py runs the Phase 2 scenarios with it switched on


def audit_table(monkeypatch):
    table = boto3.resource("dynamodb").create_table(
        TableName="ai-obs-test-history",
        KeySchema=[
            {"AttributeName": "job_id", "KeyType": "HASH"},
            {"AttributeName": "sequence", "KeyType": "RANGE"},
        ],
        AttributeDefinitions=[
            {"AttributeName": "job_id", "AttributeType": "S"},
            {"AttributeName": "sequence", "AttributeType": "N"},
        ],
        BillingMode="PAY_PER_REQUEST",
    )
    monkeypatch.setenv("AUDIT_TABLE_NAME", table.name)
    original = JobStore.__init__

    def with_audit(self, table_, index_name="", now=utc_now, audit=None):
        original(self, table_, index_name, now, audit or AuditLog(table.name))

    monkeypatch.setattr(JobStore, "__init__", with_audit)
    return table


@pytest.fixture
def audited(monkeypatch):
    with phase2.mock_aws():
        ingestion_module.get_service.cache_clear()
        table = audit_table(monkeypatch)
        lab = phase2.Pipeline(monkeypatch)
        lab.history = lambda: sorted(
            table.scan()["Items"], key=lambda r: (r["job_id"], r["sequence"])
        )
        lab.audit_table = table
        yield lab
    ingestion_module.get_service.cache_clear()


def test_history_of_a_normal_job(audited):
    [job_id] = audited.ingest(VALID)
    audited.dispatch()
    audited.work()
    records = audited.history()
    assert [(r.get("previous_state"), r["new_state"]) for r in records] == [
        (None, "INGESTED"),
        ("INGESTED", "DISPATCHING"),
        ("DISPATCHING", "QUEUED"),
        ("QUEUED", "PROCESSING"),
        ("PROCESSING", "COMPLETED"),
    ]
    assert [int(r["sequence"]) for r in records] == [1, 2, 3, 4, 5]
    assert audited.job(job_id)["audit_sequence"] == 5
    assert {r["correlation_id"] for r in records} == {job_id}
    assert [r["trace_id"] for r in records] == [
        phase2.INGESTION_TRACE,
        *[phase2.DISPATCH_TRACE] * 2,
        *[phase2.WORKER_TRACE] * 2,
    ]


def test_no_change_without_its_record(audited):
    [job_id] = audited.ingest(VALID)
    before = audited.job(job_id)
    audited.audit_table.delete()
    assert audited.dispatch() == {"failed": 1}
    assert audited.job(job_id) == before


def test_history_holds_no_claim_content(audited):
    audited.ingest(VALID)
    phase3.use_agent(audited, change={"summary": "SECRET SUMMARY"})
    audited.dispatch()
    audited.work()
    text = json.dumps(audited.history(), default=str)
    claim = json.loads((CLAIMS_DIR / VALID).read_text(encoding="utf-8"))
    for private in ("SECRET SUMMARY", claim["claim_id"], str(claim["total_charge_amount"])):
        assert private not in text


def test_failure_reason_is_a_static_code(audited):
    audited.ingest(VALID)
    phase3.use_agent(audited, change={"needs_investigation": True})
    audited.dispatch()
    audited.work()
    assert audited.history()[-1]["reason"] == "agent_flag_mismatch"


# Uploads that never became a job


@pytest.fixture
def intake(pipeline):
    def make(max_versions=1000, has_time=lambda: True, run=False):
        checker = IntakeChecker(
            pipeline.s3,
            pipeline.table,
            BUCKET,
            "claims/incoming/",
            IntakeSettings(900, 168, max_versions),
            lambda: phase2.datetime.now(phase2.UTC) + timedelta(seconds=pipeline.age),
            worker_module.logger,
        )
        return (checker.run if run else checker.find_missing)(has_time)

    pipeline.age = 901  # S3 timestamps are real time, so move the checker's clock instead
    return make


def lose(pipeline, count, prefix="claims/incoming/"):
    for i in range(count):
        pipeline.s3.put_object(Bucket=BUCKET, Key=f"{prefix}lost-{i}.json", Body=b"{}")


def test_only_the_lost_upload_is_reported(pipeline, intake):
    pipeline.ingest(VALID, "08-invalid-missing-claim-id.json")
    lose(pipeline, 1)
    report = intake()
    assert (report.eligible, len(report.missing)) == (3, 1)
    assert report.missing[0].key.endswith("lost-0.json")


def test_every_version_counts(pipeline, intake):
    pipeline.ingest(VALID)
    lose(pipeline, 1)
    lose(pipeline, 1)
    assert len(intake().missing) == 2


@pytest.mark.parametrize("age", [899, 168 * 3600 + 60])
def test_new_and_old_files_are_left_alone(pipeline, intake, age):
    lose(pipeline, 1)
    pipeline.age = age
    assert intake().eligible == 0


def test_other_files_are_ignored(pipeline, intake):
    lose(pipeline, 1, prefix="other/")
    pipeline.s3.put_object(Bucket=BUCKET, Key="claims/incoming/notes.txt", Body=b"x")
    assert intake().eligible == 0


def test_more_files_than_one_lookup_holds(pipeline, intake):
    pipeline.ingest(VALID)
    lose(pipeline, 205)
    assert len(intake().missing) == 205


def test_unfinished_check_publishes_no_number(pipeline, intake, recorded):
    lose(pipeline, 3)
    assert intake(max_versions=2, run=True).complete is False
    assert intake(has_time=lambda: False, run=True).complete is False
    assert "MissingIngestions" not in recorded.sums()
    assert intake(run=True).complete
    assert recorded.sums()["MissingIngestions"] == 3


def test_unread_records_are_not_called_missing(pipeline, intake, monkeypatch):
    lose(pipeline, 1)
    client = pipeline.table.meta.client
    monkeypatch.setattr(
        client,
        "batch_get_item",
        lambda RequestItems: {"Responses": {}, "UnprocessedKeys": RequestItems},  # noqa: N803
    )
    with pytest.raises(RuntimeError, match="job_lookup_incomplete"):
        intake()


def test_recovery_creates_one_job_even_if_sent_twice(pipeline, intake):
    body = (CLAIMS_DIR / VALID).read_bytes()
    pipeline.s3.put_object(Bucket=BUCKET, Key="claims/incoming/lost.json", Body=body)
    missing = intake().missing
    queue = pipeline.sqs.create_queue(QueueName="intake")["QueueUrl"]
    assert recover(pipeline.sqs, queue, BUCKET, missing, 20) == 1
    recover(pipeline.sqs, queue, BUCKET, missing, 20)
    messages = pipeline.sqs.receive_message(QueueUrl=queue, MaxNumberOfMessages=10)["Messages"]
    records = [pipeline.record(m["Body"], m["MessageId"]) for m in messages]
    assert len(records) == 2
    ingestion_module.handler({"Records": records}, FakeContext())
    [job] = pipeline.jobs()
    assert job["job_id"] == missing[0].job_id
    assert intake().missing == []


def test_recovery_is_limited(pipeline, intake):
    lose(pipeline, 5)
    queue = pipeline.sqs.create_queue(QueueName="intake")["QueueUrl"]
    assert recover(pipeline.sqs, queue, BUCKET, intake().missing, 2) == 2


# Checks on the agent's answer


FLAGGED = "03-institutional-inpatient.json"


def answer_for(name, **change):
    body = (CLAIMS_DIR / name).read_bytes()
    claim = Claim.model_validate_json(body)
    rules = policy_rules(claim, LIMIT)
    flagged = not all(rule.passed for rule in rules)
    values = {
        "claim_id": claim.claim_id,
        "claim_type": claim.claim_type,
        "line_count": len(claim.lines),
        "total_charge_amount": claim.total_charge_amount,
        "review_limit": LIMIT,
        "percent_of_limit": percent(claim.total_charge_amount, LIMIT),
        "summary": "Fine.",
        "policy_rules": rules,
        "needs_investigation": flagged,
        "investigation_items": ["Check it."] if flagged else [],
        "tools_used": list(TOOL_RESULTS),
        "tool_evidence": [tool_evidence(n, claim, "file", LIMIT) for n in TOOL_RESULTS],
        "model_id": "m",
        "input_tokens": 1,
        "output_tokens": 1,
    }
    return claim, ClaimAnalysis.model_validate(values | change)


@pytest.mark.parametrize("path", sorted(CLAIMS_DIR.glob("0[1-7]-*.json")), ids=lambda p: p.stem)
def test_correct_answers_pass_for_every_valid_sample(path):
    claim, answer = answer_for(path.name)
    assert find_problem(claim, "file", answer, LIMIT) is None


def test_a_flagged_sample_exists():
    assert answer_for(FLAGGED)[1].needs_investigation


def changed_rules(name, edit):
    rules = answer_for(name)[1].policy_rules
    return edit([r.model_dump() for r in rules])


def flip(rules):
    rules[0]["passed"] = not rules[0]["passed"]
    return rules


@pytest.mark.parametrize(
    ("name", "change", "code"),
    [
        (VALID, {"policy_rules": changed_rules(VALID, flip)}, "agent_rule_mismatch"),
        (VALID, {"policy_rules": changed_rules(VALID, lambda r: r[1:])}, "agent_rule_mismatch"),
        (FLAGGED, {"needs_investigation": False}, "agent_flag_mismatch"),
        (VALID, {"needs_investigation": True}, "agent_flag_mismatch"),
        (VALID, {"percent_of_limit": "99.0"}, "agent_percent_mismatch"),
        (FLAGGED, {"investigation_items": []}, "agent_investigation_items_mismatch"),
        (VALID, {"investigation_items": ["x"]}, "agent_investigation_items_mismatch"),
        (VALID, {"tool_evidence": []}, "agent_tool_evidence_missing"),
        (VALID, {"tools_used": ["read_claim"]}, "agent_tool_evidence_missing"),
    ],
)
def test_wrong_answers_are_refused(name, change, code):
    claim, answer = answer_for(name, **change)
    assert find_problem(claim, "file", answer, LIMIT) == code


def test_evidence_must_be_for_this_file_and_these_results():
    claim, answer = answer_for(VALID)
    assert find_problem(claim, "other", answer, LIMIT) == "agent_tool_evidence_mismatch"
    answer.tool_evidence[1].result_sha256 = "0" * 64
    assert find_problem(claim, "file", answer, LIMIT) == "agent_tool_evidence_mismatch"


@pytest.mark.parametrize(
    ("summary", "unsupported"),
    [
        ("Total $300.75 is 6.0% of the $5,000.00 limit.", 0),
        ("Total $300.57 across 2 lines.", 1),
        ("It uses 60% of the limit.", 1),
        ("No numbers here.", 0),
    ],
)
def test_numbers_in_the_summary(summary, unsupported):
    claim, answer = answer_for(VALID, summary=summary)
    assert assess_text(claim, answer).unsupported == unsupported


def test_odd_number_is_reported_but_does_not_fail_the_job(pipeline, recorded):
    [job_id] = pipeline.ingest(VALID)
    phase3.use_agent(pipeline, change={"summary": "The total is $999.99."})
    pipeline.dispatch()
    assert pipeline.work() == []
    checks = pipeline.job(job_id)["processing_result"]["verification"]
    assert (checks["policy_rules"], checks["summary_figures"]) == ("verified", "unsupported")
    assert recorded.sums()["UnsupportedSummaryFigures"] == 1
