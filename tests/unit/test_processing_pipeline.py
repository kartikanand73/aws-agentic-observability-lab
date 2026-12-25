"""Phase 2 scenarios. Section numbers match the test list in the Phase 2 specification."""

import contextlib
import io
import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace

import boto3
import pytest
from botocore.exceptions import ClientError, ReadTimeoutError
from moto import mock_aws

from dispatcher import handler as dispatcher_module
from dispatcher.service import DispatchService, DispatchSettings
from infra.processing import INDEX_ATTRIBUTES, STATUS_INDEX
from ingestion import handler as ingestion_module
from processing import handler as worker_module
from processing.analyzer import DeterministicAnalyzer
from processing.service import Delivery, ProcessingService, WorkerSettings
from shared.job_store import JobStore
from shared.lifecycle import ALLOWED_TRANSITIONS, IllegalTransitionError, JobStatus
from shared.messages import ProcessingMessage
from shared.models import ClaimType
from shared.structured_logging import log_context
from tests.unit.conftest import BUCKET, CLAIMS_DIR, FakeContext, LogCapture

INGESTION_TRACE = "1-11111111-aaaaaaaaaaaaaaaaaaaaaaaa"
DISPATCH_TRACE = "1-22222222-bbbbbbbbbbbbbbbbbbbbbbbb"
WORKER_TRACE = "1-33333333-cccccccccccccccccccccccc"
VALID = "02-professional-multi-line.json"
MAX_RECEIVES = 5


class Clock:
    def __init__(self):
        self.time = datetime(2026, 12, 25, 12, 0, tzinfo=UTC)

    def __call__(self):
        return self.time

    def advance(self, seconds):
        self.time += timedelta(seconds=seconds)


class Pipeline:
    """The three functions wired to in-memory S3, SQS and DynamoDB, with a movable clock."""

    def __init__(self, monkeypatch):
        self.monkeypatch = monkeypatch
        self.clock = Clock()
        self.s3 = boto3.client("s3")
        self.s3.create_bucket(Bucket=BUCKET)
        self.s3.put_bucket_versioning(Bucket=BUCKET, VersioningConfiguration={"Status": "Enabled"})
        self.table = boto3.resource("dynamodb").create_table(
            TableName="ai-obs-test-jobs",
            KeySchema=[{"AttributeName": "job_id", "KeyType": "HASH"}],
            AttributeDefinitions=[
                {"AttributeName": n, "AttributeType": "S"}
                for n in ("job_id", "status", "created_at")
            ],
            GlobalSecondaryIndexes=[
                {
                    "IndexName": STATUS_INDEX,
                    "KeySchema": [
                        {"AttributeName": "status", "KeyType": "HASH"},
                        {"AttributeName": "created_at", "KeyType": "RANGE"},
                    ],
                    "Projection": {
                        "ProjectionType": "INCLUDE",
                        "NonKeyAttributes": INDEX_ATTRIBUTES,
                    },
                }
            ],
            BillingMode="PAY_PER_REQUEST",
        )
        self.sqs = boto3.client("sqs")
        self.dlq = self.sqs.create_queue(QueueName="processing-dlq")["QueueUrl"]
        dlq_arn = self.sqs.get_queue_attributes(QueueUrl=self.dlq, AttributeNames=["QueueArn"])[
            "Attributes"
        ]["QueueArn"]
        self.queue = self.sqs.create_queue(
            QueueName="processing",
            Attributes={
                "VisibilityTimeout": "0",  # redeliver at once instead of after two minutes
                "RedrivePolicy": json.dumps(
                    {"deadLetterTargetArn": dlq_arn, "maxReceiveCount": MAX_RECEIVES}
                ),
            },
        )["QueueUrl"]
        self.store = JobStore(self.table, STATUS_INDEX, self.clock)
        self.set_services()

    def set_services(self, *, sqs=None, dispatch_store=None, worker_store=None, analyzer=None):
        self.dispatcher = DispatchService(
            dispatch_store or self.store,
            sqs or self.sqs,
            self.queue,
            DispatchSettings(120, 3600, 3, 200),
            dispatcher_module.logger,
        )
        self.worker = self.make_worker(worker_store, analyzer)
        self.monkeypatch.setattr(dispatcher_module, "get_service", lambda: self.dispatcher)
        self.monkeypatch.setattr(worker_module, "get_service", lambda: self.worker)

    def make_worker(self, store=None, analyzer=None):
        return ProcessingService(
            store or self.store,
            self.s3,
            analyzer or DeterministicAnalyzer(Decimal("5000.00")),
            WorkerSettings(45, 3600, MAX_RECEIVES),
            worker_module.logger,
        )

    # --- steps ---

    def ingest(self, *names, change=None):
        """Upload sample files and run the real ingestion function. Returns the job IDs."""
        self.trace(INGESTION_TRACE)
        before = {j["job_id"] for j in self.jobs()}
        records = []
        for name in names:
            body = (CLAIMS_DIR / name).read_bytes()
            if change:
                body = json.dumps(json.loads(body) | change).encode()
            key = f"claims/incoming/{name}"
            version = self.s3.put_object(Bucket=BUCKET, Key=key, Body=body)["VersionId"]
            event = {
                "id": f"event-{version}",
                "detail-type": "Object Created",
                "source": "aws.s3",
                "time": self.clock().isoformat(),
                "detail": {
                    "bucket": {"name": BUCKET},
                    "object": {"key": key, "size": len(body), "version-id": version},
                },
            }
            records.append(self.record(json.dumps(event), f"ingest-{version}"))
        ingestion_module.handler({"Records": records}, FakeContext())
        new = [j["job_id"] for j in self.jobs() if j["job_id"] not in before]
        for job_id in new:  # ingestion uses the real clock; align it with the test clock
            self.table.update_item(
                Key={"job_id": job_id},
                UpdateExpression="SET created_at = :t",
                ExpressionAttributeValues={":t": self.clock().isoformat()},
            )
        return new

    def dispatch(self):
        self.trace(DISPATCH_TRACE)
        context = FakeContext()
        context.get_remaining_time_in_millis = lambda: 60_000
        return dispatcher_module.handler({}, context)

    def record(self, body, message_id="m0", receive_count=1, trace_header=None):
        attributes = {
            "ApproximateReceiveCount": str(receive_count),
            "SentTimestamp": str(int(self.clock().timestamp() * 1000)),
        }
        if trace_header:
            attributes["AWSTraceHeader"] = trace_header
        return {
            "messageId": message_id,
            "receiptHandle": "r",
            "body": body,
            "attributes": attributes,
            "messageAttributes": {},
            "eventSource": "aws:sqs",
            "eventSourceARN": "arn:aws:sqs:us-east-1:123456789012:processing",
            "awsRegion": "us-east-1",
        }

    def receive(self):
        """Take messages as Lambda would. They stay on the queue until acknowledged."""
        response = self.sqs.receive_message(
            QueueUrl=self.queue, MaxNumberOfMessages=10, AttributeNames=["All"]
        )
        return response.get("Messages", [])

    def lose_messages(self):
        for message in self.receive():
            self.sqs.delete_message(QueueUrl=self.queue, ReceiptHandle=message["ReceiptHandle"])

    def work(self, messages=None, trace_header=None):
        """Deliver messages to the worker and delete those it acknowledges."""
        self.trace(WORKER_TRACE)
        messages = self.receive() if messages is None else messages
        if not messages:
            return []
        records = [
            self.record(
                m["Body"],
                m["MessageId"],
                m["Attributes"]["ApproximateReceiveCount"],
                trace_header,
            )
            for m in messages
        ]
        response = worker_module.handler({"Records": records}, FakeContext())
        failed = [f["itemIdentifier"] for f in response["batchItemFailures"]]
        for message in messages:
            if message["MessageId"] not in failed:
                self.sqs.delete_message(QueueUrl=self.queue, ReceiptHandle=message["ReceiptHandle"])
        return failed

    def trace(self, trace_id):
        self.monkeypatch.setenv("_X_AMZN_TRACE_ID", f"Root={trace_id};Parent=1;Sampled=1")

    # --- views ---

    def jobs(self):
        return self.table.scan()["Items"]

    def job(self, job_id):
        return self.table.get_item(Key={"job_id": job_id})["Item"]

    def status(self, job_id):
        return self.job(job_id)["status"]

    def depth(self, queue=None):
        attributes = self.sqs.get_queue_attributes(
            QueueUrl=queue or self.queue, AttributeNames=["ApproximateNumberOfMessages"]
        )
        return int(attributes["Attributes"]["ApproximateNumberOfMessages"])


@pytest.fixture
def pipeline(monkeypatch):
    with mock_aws():
        ingestion_module.get_service.cache_clear()
        yield Pipeline(monkeypatch)
    ingestion_module.get_service.cache_clear()


@pytest.fixture
def logs(monkeypatch):
    """Capture all three functions, which each have their own logger object."""
    stream = io.StringIO()
    handlers = {
        m.logger.registered_handler for m in (ingestion_module, dispatcher_module, worker_module)
    }
    previous = [(h, h.setStream(stream)) for h in handlers]
    yield LogCapture(stream)
    for handler, old in previous:
        handler.setStream(old)


class FaultyStore(JobStore):
    """Fails chosen transitions, before or after the write reaches DynamoDB."""

    def __init__(self, pipeline, target, *, after_write=False, times=99):
        super().__init__(pipeline.table, STATUS_INDEX, pipeline.clock)
        self._fault = (target, after_write)
        self.remaining = times

    def transition(self, job_id, target, **kwargs):
        fail_on, after_write = self._fault
        if target is not fail_on or self.remaining == 0:
            return super().transition(job_id, target, **kwargs)
        self.remaining -= 1
        if after_write:
            super().transition(job_id, target, **kwargs)
        raise ReadTimeoutError(endpoint_url="dynamodb")


class FaultySqs:
    def __init__(self, pipeline, error, *, deliver=False):
        self._pipeline, self._error, self._deliver = pipeline, error, deliver

    def send_message(self, **kwargs):
        if self._deliver:
            self._pipeline.sqs.send_message(**kwargs)
        raise self._error


def sqs_error(status):
    return ClientError(
        {
            "Error": {"Code": "AccessDenied" if status < 500 else "InternalError"},
            "ResponseMetadata": {"HTTPStatusCode": status},
        },
        "SendMessage",
    )


# 1. Successful scheduled processing


def test_01_scheduled_processing_completes_a_job(pipeline, logs):
    [job_id] = pipeline.ingest(VALID)
    pipeline.clock.advance(240)
    assert pipeline.dispatch() == {"dispatched": 1}
    assert pipeline.status(job_id) == "QUEUED"
    pipeline.clock.advance(2)
    assert pipeline.work() == []

    job = pipeline.job(job_id)
    assert job["status"] == "COMPLETED"
    assert job["processing_result"] == {
        "analyzer": "deterministic",
        "analyzer_version": "1.0",
        "claim_type": "professional",
        "category": "medical",
        "line_count": 3,
        "total_charge_amount": Decimal("300.75"),
        "currency": "USD",
        "review_threshold": Decimal("5000.00"),
        "exceeds_threshold": False,
    }
    assert "lease_expires_at" not in job
    [claimed] = logs.lines("dispatch_claimed")
    assert claimed["scheduling_wait_ms"] == 240_000
    [completed] = logs.lines("job_completed")
    assert completed["end_to_end_ms"] == 242_000


# 2. Multiple eligible jobs, 3. Rejected and finished jobs ignored


def test_02_03_every_valid_job_completes_and_rejected_jobs_are_ignored(pipeline):
    pipeline.ingest(*[p.name for p in CLAIMS_DIR.glob("*.json")])
    rejected = {j["job_id"]: j for j in pipeline.jobs() if j["status"] == "REJECTED"}
    assert pipeline.dispatch() == {"dispatched": 7}
    pipeline.work()
    done = [j for j in pipeline.jobs() if j["status"] == "COMPLETED"]
    assert (len(done), len(rejected)) == (7, 3)
    assert {j["job_id"]: j for j in pipeline.jobs() if j["status"] == "REJECTED"} == rejected
    flagged = [j["claim_id"] for j in done if j["processing_result"]["exceeds_threshold"]]
    assert flagged == ["CLM-00000003"]
    assert pipeline.dispatch() == {}  # nothing left, so finished jobs are never picked up


def test_02_pagination_reaches_every_job(pipeline):
    [job_id] = pipeline.ingest(VALID)
    template = pipeline.job(job_id)
    with pipeline.table.batch_writer() as batch:
        for i in range(119):
            batch.put_item(Item=template | {"job_id": f"copy-{i}"})
    assert pipeline.dispatch() == {"dispatched": 120}
    assert pipeline.depth() == 120


def test_02_dispatcher_stops_cleanly_when_time_runs_out(pipeline):
    pipeline.ingest(VALID, "01-professional-office-visit.json")
    answers = iter([True, False])
    assert pipeline.dispatcher.run(lambda: next(answers)) == {"dispatched": 1, "stopped_early": 1}
    assert pipeline.dispatch() == {"dispatched": 1}


# 4. Duplicate dispatch


def test_04_overlapping_dispatchers_publish_once(pipeline, logs):
    pipeline.ingest(VALID)
    stale = list(pipeline.store.find(JobStatus.INGESTED))
    assert pipeline.dispatch() == {"dispatched": 1}
    # A second run whose index read happened before the first run's claim.
    pipeline.monkeypatch.setattr(
        pipeline.store, "find", lambda s, expired_only=False: [] if expired_only else stale
    )
    assert pipeline.dispatch() == {"claim_lost": 1}
    assert pipeline.depth() == 1
    assert logs.lines("dispatch_claim_lost")[0]["current_status"] == "QUEUED"


# 5. Duplicate SQS delivery


def test_05_duplicate_message_does_not_change_a_finished_job(pipeline, logs):
    [job_id] = pipeline.ingest(VALID)
    pipeline.dispatch()
    messages = pipeline.receive()
    pipeline.work(messages)
    finished = pipeline.job(job_id)
    assert pipeline.work(messages) == []
    assert pipeline.job(job_id) == finished
    assert logs.lines("duplicate_delivery")[0]["current_status"] == "COMPLETED"
    assert len(logs.lines("job_completed")) == 1


# 6. Concurrent worker execution


class DuringAnalysis(DeterministicAnalyzer):
    """Runs a callback once, while the first worker holds the lease."""

    def __init__(self, callback):
        super().__init__(Decimal("5000.00"))
        self._callback = callback

    def analyze(self, claim, job):
        callback, self._callback = self._callback, lambda: None
        callback()
        return super().analyze(claim, job)


def run_worker(pipeline, worker, message):
    worker.process(
        ProcessingMessage.model_validate_json(message["Body"]),
        Delivery("rival", 1, pipeline.clock(), None),
    )


def test_06_second_worker_backs_off_while_the_lease_is_live(pipeline, monkeypatch):
    [job_id] = pipeline.ingest(VALID)
    pipeline.dispatch()
    messages = pipeline.receive()
    rival = pipeline.make_worker()
    attempts = []

    def intrude():
        run_worker(pipeline, rival, messages[0])
        attempts.append(int(pipeline.job(job_id)["processing_attempts"]))

    # The rival logs from inside the first worker's block, so give it a separate logger.
    rival._logger = SilentLogger()
    pipeline.set_services(analyzer=DuringAnalysis(intrude))
    assert pipeline.work(messages) == []
    assert attempts == [1]
    assert pipeline.status(job_id) == "COMPLETED"


class SilentLogger:
    def append_context_keys(self, **_):
        return contextlib.nullcontext()

    def __getattr__(self, _):
        return lambda *a, **k: None


def test_06_only_the_first_of_many_claims_wins(pipeline):
    """Order of writes only. The live test races real clients, because moto is not atomic."""
    [job_id] = pipeline.ingest(VALID)
    pipeline.dispatch()
    wins = [
        pipeline.store.transition(
            job_id,
            JobStatus.PROCESSING,
            token=f"worker-{i}",
            sources=[JobStatus.QUEUED],
            expired_sources=[JobStatus.PROCESSING],
            lease_seconds=45,
        ).applied
        for i in range(8)
    ]
    assert wins == [True] + [False] * 7


# 7. Failed SQS publication


def test_07_refused_publish_releases_the_job_for_the_next_run(pipeline, logs):
    [job_id] = pipeline.ingest(VALID)
    pipeline.set_services(sqs=FaultySqs(pipeline, sqs_error(403)))
    assert pipeline.dispatch() == {"publish_failed": 1}
    assert pipeline.status(job_id) == "INGESTED"
    assert logs.lines("publish_failed")[0]["error_code"] == "AccessDenied"
    pipeline.set_services()
    assert pipeline.dispatch() == {"dispatched": 1}


@pytest.mark.parametrize("error", [ReadTimeoutError(endpoint_url="sqs"), sqs_error(500)])
def test_07_unclear_publish_is_retried_only_after_the_lease_expires(pipeline, error):
    [job_id] = pipeline.ingest(VALID)
    pipeline.set_services(sqs=FaultySqs(pipeline, error))
    assert pipeline.dispatch() == {"publish_unknown": 1}
    assert pipeline.status(job_id) == "DISPATCHING"
    pipeline.set_services()
    pipeline.clock.advance(119)
    assert pipeline.dispatch() == {}
    pipeline.clock.advance(1)
    assert pipeline.dispatch() == {"dispatched": 1}


def test_07_crash_after_claim_is_recovered(pipeline, logs):
    [job_id] = pipeline.ingest(VALID)
    pipeline.set_services(
        dispatch_store=FaultyStore(pipeline, JobStatus.DISPATCHING, after_write=True)
    )
    assert pipeline.dispatch() == {"failed": 1}
    pipeline.set_services()
    pipeline.clock.advance(300)
    assert pipeline.dispatch() == {"dispatched": 1}
    pipeline.work()
    assert pipeline.status(job_id) == "COMPLETED"
    assert logs.lines("lease_recovered")[0]["previous_status"] == "DISPATCHING"


# 8. Published, but the database update failed


def test_08_worker_accepts_a_job_whose_confirmation_failed(pipeline, logs):
    [job_id] = pipeline.ingest(VALID)
    pipeline.set_services(dispatch_store=FaultyStore(pipeline, JobStatus.QUEUED))
    assert pipeline.dispatch() == {"confirm_failed": 1}
    assert pipeline.status(job_id) == "DISPATCHING"
    pipeline.work()
    assert pipeline.status(job_id) == "COMPLETED"
    assert logs.lines("processing_started")[0]["previous_status"] == "DISPATCHING"


def test_08_unknown_publish_that_arrived_is_processed_once(pipeline):
    [job_id] = pipeline.ingest(VALID)
    pipeline.set_services(
        sqs=FaultySqs(pipeline, ReadTimeoutError(endpoint_url="sqs"), deliver=True)
    )
    pipeline.dispatch()
    pipeline.work()
    assert pipeline.status(job_id) == "COMPLETED"
    pipeline.set_services()
    pipeline.clock.advance(300)
    assert pipeline.dispatch() == {}


def test_08_worker_finishing_before_confirmation_is_not_overwritten(pipeline, logs):
    [job_id] = pipeline.ingest(VALID)

    class EagerQueue:
        def send_message(self, **kwargs):
            response = pipeline.sqs.send_message(**kwargs)
            worker = pipeline.make_worker()
            worker._logger = SilentLogger()
            run_worker(pipeline, worker, {"Body": kwargs["MessageBody"]})
            return response

    pipeline.set_services(sqs=EagerQueue())
    assert pipeline.dispatch() == {"dispatched": 1}
    assert pipeline.status(job_id) == "COMPLETED"
    assert logs.lines("dispatch_confirm_superseded")[0]["current_status"] == "COMPLETED"


# 9. Worker timeout and recovery


def abandon(pipeline, message):
    """Leave the job as a worker killed by the Lambda timeout would."""

    class Killed(BaseException):
        pass

    def die():
        raise Killed

    worker = pipeline.make_worker(analyzer=DuringAnalysis(die))
    worker._logger = SilentLogger()
    with pytest.raises(Killed):
        run_worker(pipeline, worker, message)


def test_09_redelivery_after_a_worker_timeout_completes_the_job(pipeline, logs):
    [job_id] = pipeline.ingest(VALID)
    pipeline.dispatch()
    messages = pipeline.receive()
    abandon(pipeline, messages[0])
    assert pipeline.status(job_id) == "PROCESSING"
    pipeline.clock.advance(120)  # the visibility timeout
    assert pipeline.work(messages) == []
    job = pipeline.job(job_id)
    assert (job["status"], job["processing_attempts"]) == ("COMPLETED", 2)
    [recovered] = logs.lines("lease_recovered")
    assert (recovered["previous_status"], recovered["new_status"]) == ("PROCESSING", "PROCESSING")


def test_09_late_worker_cannot_overwrite_the_recovered_result(pipeline, logs):
    [job_id] = pipeline.ingest(VALID)
    pipeline.dispatch()
    messages = pipeline.receive()
    rival = pipeline.make_worker()
    rival._logger = SilentLogger()

    def stall():
        pipeline.clock.advance(46)
        run_worker(pipeline, rival, messages[0])

    pipeline.set_services(analyzer=DuringAnalysis(stall))
    assert pipeline.work(messages) == []
    assert pipeline.job(job_id)["processing_message_id"] == "rival"
    assert logs.lines("duplicate_result_discarded")
    assert not logs.lines("job_completed")


# 10. Expired processing leases


def test_10_dispatcher_recovers_an_expired_processing_lease(pipeline):
    [job_id] = pipeline.ingest(VALID)
    pipeline.dispatch()
    messages = pipeline.receive()
    abandon(pipeline, messages[0])
    pipeline.lose_messages()  # no message is left to retry
    pipeline.clock.advance(44)
    assert pipeline.dispatch() == {}
    pipeline.clock.advance(1)
    assert pipeline.dispatch() == {"dispatched": 1}
    pipeline.work()
    assert pipeline.status(job_id) == "COMPLETED"


def test_10_lost_message_is_sent_again(pipeline):
    [job_id] = pipeline.ingest(VALID)
    pipeline.dispatch()
    pipeline.lose_messages()
    pipeline.clock.advance(3600)
    assert pipeline.dispatch() == {"dispatched": 1}
    pipeline.work()
    assert pipeline.status(job_id) == "COMPLETED"


def test_10_recovery_gives_up_after_the_limit(pipeline, logs):
    [job_id] = pipeline.ingest(VALID)
    pipeline.dispatch()
    for _ in range(3):
        pipeline.lose_messages()
        pipeline.clock.advance(3600)
        assert pipeline.dispatch() == {"dispatched": 1}
    pipeline.clock.advance(3600)
    assert pipeline.dispatch() == {"exhausted": 1}
    assert pipeline.job(job_id)["failure_code"] == "recovery_attempts_exhausted"
    assert logs.lines("job_failed")[0]["new_status"] == "FAILED"


# 11. Dead-letter queue behavior


def test_11_repeated_failure_ends_failed_and_in_the_dlq(pipeline, logs):
    [bad] = pipeline.ingest(VALID)
    pipeline.table.update_item(
        Key={"job_id": bad},
        UpdateExpression="SET source_version_id = :v",
        ExpressionAttributeValues={":v": "missing-version"},
    )
    [good] = pipeline.ingest("01-professional-office-visit.json")
    pipeline.dispatch()
    first = pipeline.work()
    assert len(first) == 1  # partial batch: only the bad message is retried
    assert (pipeline.status(good), pipeline.status(bad)) == ("COMPLETED", "QUEUED")
    for _ in range(MAX_RECEIVES - 1):
        assert pipeline.work() == first
    assert pipeline.job(bad)["failure_code"] == "receive_attempts_exhausted"
    assert pipeline.receive() == []
    assert pipeline.depth(pipeline.dlq) == 1
    assert len(logs.lines("job_released_for_retry")) == MAX_RECEIVES - 1
    assert pipeline.dispatch() == {}


def test_11_malformed_and_unknown_messages_are_not_acknowledged(pipeline, logs):
    [job_id] = pipeline.ingest(VALID)
    pipeline.dispatch()
    [real] = pipeline.receive()
    unknown = json.loads(real["Body"]) | {"job_id": "unknown"}
    context = FakeContext()
    response = worker_module.handler(
        {"Records": [pipeline.record("{}", "bad"), pipeline.record(json.dumps(unknown), "lost")]},
        context,
    )
    assert [f["itemIdentifier"] for f in response["batchItemFailures"]] == ["bad", "lost"]
    assert logs.lines("malformed_message") and logs.lines("job_not_found")


@pytest.mark.parametrize(
    ("change", "code"),
    [("hash", "content_hash_mismatch"), ("schema", "claim_no_longer_valid")],
)
def test_11_permanent_problems_fail_without_retries(pipeline, change, code):
    [job_id] = pipeline.ingest(VALID)
    if change == "hash":
        update, values = "SET content_sha256 = :v", {":v": "0" * 64}
    else:
        body = b'{"not": "a claim"}'
        key = pipeline.job(job_id)["source_key"]
        version = pipeline.s3.put_object(Bucket=BUCKET, Key=key, Body=body)["VersionId"]
        update, values = "SET source_version_id = :v REMOVE content_sha256", {":v": version}
    pipeline.table.update_item(
        Key={"job_id": job_id}, UpdateExpression=update, ExpressionAttributeValues=values
    )
    pipeline.dispatch()
    assert pipeline.work() == []
    assert (pipeline.status(job_id), pipeline.job(job_id)["failure_code"]) == ("FAILED", code)


def test_11_failed_commit_is_retried(pipeline):
    [job_id] = pipeline.ingest(VALID)
    pipeline.dispatch()
    pipeline.set_services(worker_store=FaultyStore(pipeline, JobStatus.COMPLETED, times=1))
    assert len(pipeline.work()) == 1
    assert pipeline.work() == []
    assert pipeline.status(job_id) == "COMPLETED"


def test_11_commit_saved_but_reply_lost_keeps_one_result(pipeline, logs):
    [job_id] = pipeline.ingest(VALID)
    pipeline.dispatch()
    pipeline.set_services(
        worker_store=FaultyStore(pipeline, JobStatus.COMPLETED, after_write=True, times=1)
    )
    assert len(pipeline.work()) == 1
    saved = pipeline.job(job_id)
    assert saved["status"] == "COMPLETED"
    assert pipeline.work() == []
    assert pipeline.job(job_id) == saved


# 12. Correlation ID continuity, 13. Trace context capture


def test_12_13_ids_survive_all_three_functions(pipeline, logs):
    [job_id] = pipeline.ingest(VALID)
    pipeline.dispatch()
    [message] = pipeline.receive()
    body = json.loads(message["Body"])
    assert body["correlation_id"] == body["job_id"] == job_id
    assert body["ingestion_trace_id"] == INGESTION_TRACE
    assert body["dispatch_trace_id"] == DISPATCH_TRACE
    pipeline.work([message], trace_header=f"Root={DISPATCH_TRACE};Parent=2;Sampled=1")

    for event in ("claim_ingested", "job_queued", "job_completed"):
        [line] = logs.lines(event)
        assert line["correlation_id"] == job_id
        assert line["ingestion_trace_id"] == INGESTION_TRACE
    assert logs.lines("processing_started")[0]["upstream_trace_id"] == DISPATCH_TRACE
    job = pipeline.job(job_id)
    assert job["trace_id"] == INGESTION_TRACE  # never overwritten
    assert job["dispatch_trace_id"] == DISPATCH_TRACE
    assert job["processing_trace_id"] == WORKER_TRACE


# 14. Logging metadata isolation


REQUIRED = {
    "correlation_id",
    "job_id",
    "service",
    "environment",
    "event",
    "duration_ms",
    "ingestion_trace_id",
}


def test_14_required_fields_are_on_every_job_entry(pipeline, logs):
    pipeline.ingest(VALID, "08-invalid-missing-claim-id.json")
    pipeline.dispatch()
    pipeline.work()
    entries = [e for e in logs.lines() if "job_id" in e]
    assert len(entries) >= 9
    for entry in entries:
        assert entry.keys() >= REQUIRED, entry["message"]
        assert "retry_count" in entry or "receive_count" in entry
    changes = [
        e for e in entries if "new_status" in e and e["message"].startswith(("job_", "disp"))
    ]
    assert all("previous_status" in e for e in changes)


def test_14_records_in_one_batch_never_share_metadata(pipeline, logs):
    ids = set(pipeline.ingest(*[p.name for p in CLAIMS_DIR.glob("0[1-7]*.json")]))
    pipeline.dispatch()
    sent = {line["job_id"]: line["sqs_message_id"] for line in logs.lines("job_queued")}
    pipeline.work()
    done = logs.lines("job_completed")
    assert {e["job_id"] for e in done} == ids
    for entry in done:
        assert entry["correlation_id"] == entry["job_id"]
        assert entry["sqs_message_id"] == sent[entry["job_id"]]
    for name in ("batch_completed", "dispatch_run_completed"):
        for entry in logs.lines(name):
            assert not entry.keys() & {"job_id", "correlation_id", "sqs_message_id"}


def test_14_context_is_removed_after_an_error(logs):
    with pytest.raises(RuntimeError), log_context(worker_module.logger, job_id="a"):
        raise RuntimeError
    worker_module.logger.info("after")
    assert "job_id" not in logs.lines("after")[0]


# 15. No sensitive claim contents in logs


def test_15_no_claim_content_in_logs_or_messages(pipeline, logs):
    names = [p.name for p in CLAIMS_DIR.glob("*.json")]
    pipeline.ingest(*names)
    pipeline.dispatch()
    messages = pipeline.receive()
    pipeline.work(messages)
    assert len(logs.lines("job_completed")) == 7
    secrets = {"21064.37", "300.75"}  # computed totals
    for name in names:
        claim = json.loads((CLAIMS_DIR / name).read_text(encoding="utf-8"))
        secrets |= {claim["member_id"], claim["provider"]["name"], claim["provider"]["npi"]}
        secrets |= set(claim["diagnosis_codes"]) | {claim["total_charge_amount"]} - {"0.00"}
    exposed = logs.text + "".join(m["Body"] for m in messages)
    assert [s for s in secrets if f'"{s}"' in exposed or (len(s) > 6 and s in exposed)] == []


def test_15_errors_do_not_reveal_claim_content(pipeline, logs):
    [job_id] = pipeline.ingest(VALID)
    key = pipeline.job(job_id)["source_key"]
    body = json.dumps(
        json.loads((CLAIMS_DIR / VALID).read_bytes()) | {"member_id": "LEAKED-MEMBER"}
    ).encode()
    version = pipeline.s3.put_object(Bucket=BUCKET, Key=key, Body=body)["VersionId"]
    pipeline.table.update_item(
        Key={"job_id": job_id},
        UpdateExpression="SET source_version_id = :v REMOVE content_sha256",
        ExpressionAttributeValues={":v": version},
    )
    pipeline.dispatch()
    pipeline.work()
    assert logs.lines("job_failed")
    assert "LEAKED-MEMBER" not in logs.text


# Lifecycle rules


def test_only_documented_transitions_are_possible(pipeline):
    [job_id] = pipeline.ingest(VALID)
    before = pipeline.job(job_id)
    for source in JobStatus:
        for target in set(JobStatus) - ALLOWED_TRANSITIONS[source]:
            with pytest.raises(IllegalTransitionError):
                pipeline.store.transition(job_id, target, token="t", sources=[source])  # noqa: S106
    assert pipeline.job(job_id) == before


@pytest.mark.parametrize("final", ["REJECTED", "COMPLETED", "FAILED"])
def test_final_states_have_no_way_out(final):
    assert ALLOWED_TRANSITIONS[JobStatus(final)] == frozenset()


def test_retried_write_with_a_lost_reply_still_counts_as_ours(pipeline):
    [job_id] = pipeline.ingest(VALID)
    claim = {"token": "mine", "sources": [JobStatus.INGESTED], "lease_seconds": 60}
    assert pipeline.store.transition(job_id, JobStatus.DISPATCHING, **claim).applied
    assert pipeline.store.transition(job_id, JobStatus.DISPATCHING, **claim).applied
    other = claim | {"token": "other"}
    assert not pipeline.store.transition(job_id, JobStatus.DISPATCHING, **other).applied


def test_worker_reads_its_settings_from_the_environment(monkeypatch):
    monkeypatch.setenv("CLAIM_REVIEW_THRESHOLD", "100.00")
    claim = SimpleNamespace(
        lines=[SimpleNamespace(charge_amount=Decimal("100.01"))],
        claim_type=ClaimType.DENTAL,
        currency="USD",
    )
    result = worker_module.build_analyzer().analyze(claim, None)
    assert (result.category, result.exceeds_threshold) == ("dental", True)
