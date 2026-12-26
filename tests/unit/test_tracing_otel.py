"""The OpenTelemetry backend, with the same library version that the Lambda layer contains.

Each test starts a real process set up the way the layer does it. A local UDP socket stands in for
the Lambda trace service, and a local web server for AWS, so sent spans and headers can be checked.
"""

import base64
import hashlib
import http.server
import json
import os
import socket
import subprocess
import sys
import threading
from pathlib import Path

import pytest
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest

from infra.config import EnvConfig
from infra.functions import NEEDS_LINKS, tracing_environment
from scripts.latency_report import summarize
from scripts.trace_tree import tree
from shared.trace_context import context_from_header, parse_context

ROOT = Path(__file__).resolve().parents[2]
TRACE = "11111111aaaaaaaaaaaaaaaaaaaaaaaa"
HEADER = f"Root=1-{TRACE[:8]}-{TRACE[8:]};Parent=1234567890abcdef;Sampled=1;Lineage=1:abc:0"
INGESTED = "00-22222222bbbbbbbbbbbbbbbbbbbbbbbb-2222222222222222-01"
DISPATCHED = "00-33333333cccccccccccccccccccccccc-3333333333333333-01"

# What the layer's otel_wrapper.py does before it calls our handler.
WRAPPER = """
import importlib, json, os, sys
if os.environ["OTEL_AWS_LAMBDA_FAST_START"] == "true":
    from amazon.opentelemetry.distro.opentelemetry_lite_sdk import configure_lite_mode
    configure_lite_mode()
else:
    from opentelemetry.instrumentation.auto_instrumentation import initialize
    initialize()
from opentelemetry.instrumentation.aws_lambda import AwsLambdaInstrumentor
from opentelemetry.propagate import extract
AwsLambdaInstrumentor().instrument(
    event_context_extractor=lambda _: extract({"X-Amzn-Trace-Id": os.environ["_X_AMZN_TRACE_ID"]})
)
module, name = os.environ["ORIG_HANDLER"].rsplit(".", 1)
handler = getattr(importlib.import_module(module), name)
class Context:
    function_name, memory_limit_in_mb, aws_request_id = "test", 512, "r1"
    invoked_function_arn = "arn:aws:lambda:us-east-1:123456789012:function:test"
    def get_remaining_time_in_millis(self): return 50000
try:
    handler(json.loads(sys.argv[1]), Context())
    print("RETURNED")
except Exception as error:
    print("RAISED", type(error).__name__)
print("XRAY_SDK", "aws_xray_sdk" in sys.modules)
"""

ITEM = {
    k: {"S": v}
    for k, v in {
        "job_id": "job-1",
        "correlation_id": "job-1",
        "status": "INGESTED",
        "source_bucket": "bucket",
        "source_key": "claims/incoming/x.json",
        "source_version_id": "v",
        "created_at": "2026-12-26T18:00:00+00:00",
        "event_time": "2026-12-26T18:00:00+00:00",
        "trace_context": INGESTED,
    }.items()
}


class FakeAws(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        operation = self.headers["X-Amz-Target"].split(".")[-1]
        self.server.calls.append((operation, self.headers["X-Amzn-Trace-Id"], body))
        reply = {}
        if operation == "Query":
            reply = {"Items": [ITEM] if '"INGESTED"' in json.dumps(body) else []}
        elif operation == "GetItem":
            reply = {"Item": ITEM}
        elif operation == "SendMessage":
            digest = hashlib.md5(body["MessageBody"].encode(), usedforsecurity=False).hexdigest()
            reply = {"MessageId": "m", "MD5OfMessageBody": digest}
        self._send(json.dumps(reply).encode())

    def do_GET(self):
        self.server.calls.append(("GET", self.headers["X-Amzn-Trace-Id"], {}))
        self._send(b"<ListVersionsResult></ListVersionsResult>")

    def _send(self, body):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


class Run:
    def __init__(self, spans, calls, output):
        self.spans, self.calls, self.output = spans, calls, output

    def span(self, name):
        [found] = [s for s in self.spans if s.name == name]
        return found


SETTINGS = {
    "TABLE_NAME": "jobs",
    "AUDIT_TABLE_NAME": "history",
    "STATUS_INDEX_NAME": "index",
    "BUCKET_NAME": "bucket",
    "INCOMING_PREFIX": "claims/incoming/",
    "INGESTED_WAIT_SECONDS": "900",
    "RECOVERY_GRACE_SECONDS": "600",
    "MAX_RECOVERY_ATTEMPTS": "3",
    "INTAKE_GRACE_SECONDS": "900",
    "INTAKE_LOOKBACK_HOURS": "168",
    "INTAKE_MAX_VERSIONS": "100",
    "PROCESSING_QUEUE_URL": "https://sqs.us-east-1.amazonaws.com/123456789012/q",
    "DISPATCH_LEASE_SECONDS": "120",
    "QUEUED_LEASE_SECONDS": "3600",
    "MAX_JOBS_PER_RUN": "50",
    "PROCESSING_LEASE_SECONDS": "45",
    "MAX_RECEIVE_COUNT": "5",
    "CLAIM_REVIEW_THRESHOLD": "5000.00",
}


def invoke(suffix, handler, event, missing=()):
    """Run one invocation with exactly the tracing settings that the CDK stack gives `suffix`."""
    udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    udp.bind(("127.0.0.1", 0))
    udp.settimeout(1)
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), FakeAws)
    server.calls = []
    threading.Thread(target=server.serve_forever, daemon=True).start()
    settings = tracing_environment(EnvConfig("test", 14), suffix)
    environment = {
        **{k: v for k, v in os.environ.items() if not k.startswith(("AWS_", "OTEL_"))},
        **SETTINGS,
        **settings,
        "PYTHONPATH": str(ROOT / "src"),
        "ORIG_HANDLER": handler,
        "AWS_LAMBDA_FUNCTION_NAME": "test",
        "AWS_REGION": "us-east-1",
        "AWS_DEFAULT_REGION": "us-east-1",
        "AWS_ACCESS_KEY_ID": "TESTKEYID",
        "AWS_SECRET_ACCESS_KEY": "test",
        "AWS_ENDPOINT_URL": f"http://127.0.0.1:{server.server_port}",
        "AWS_XRAY_DAEMON_ADDRESS": f"127.0.0.1:{udp.getsockname()[1]}",
        "_X_AMZN_TRACE_ID": HEADER,
        "OTEL_PROPAGATORS": "baggage,xray,tracecontext",
        "OTEL_METRICS_EXPORTER": "none",
        "OTEL_LOGS_EXPORTER": "none",
        "OTEL_PYTHON_DISABLED_INSTRUMENTATIONS": "boto3,requests,urllib3,aws-lambda",
        "ENVIRONMENT": "test",
        "POWERTOOLS_SERVICE_NAME": "test",
    }
    environment = {k: v for k, v in environment.items() if k not in missing}
    result = subprocess.run(  # noqa: S603
        [sys.executable, "-c", WRAPPER, json.dumps(event)],
        env=environment,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    spans = []
    while True:
        try:
            packet = udp.recv(65_536).decode().split("\n", 1)[1]
        except TimeoutError:
            break
        assert packet.startswith("T1S")
        request = ExportTraceServiceRequest.FromString(base64.b64decode(packet[3:]))
        spans += [s for r in request.resource_spans for g in r.scope_spans for s in g.spans]
    udp.close()
    server.shutdown()
    server.server_close()
    assert spans, result.stderr[-2000:]
    return Run(spans, server.calls, result.stdout + result.stderr)


def attributes(span):
    return {a.key: a.value for a in span.attributes}


def queue_event(body):
    return {
        "Records": [
            {
                "messageId": "m0",
                "receiptHandle": "r",
                "body": body,
                "attributes": {"ApproximateReceiveCount": "1", "SentTimestamp": "1798310000000"},
                "messageAttributes": {},
                "eventSource": "aws:sqs",
                "eventSourceARN": "arn:aws:sqs:us-east-1:123456789012:q",
                "awsRegion": "us-east-1",
            }
        ]
    }


@pytest.fixture(scope="module")
def reconciler():
    return invoke("reconciler", "reconciler.handler.handler", {})


@pytest.fixture(scope="module")
def dispatcher():
    return invoke("dispatcher", "dispatcher.handler.handler", {})


@pytest.fixture(scope="module")
def worker():
    message = {
        "job_id": "job-1",
        "correlation_id": "job-1",
        "ingestion_trace_id": None,
        "dispatch_trace_id": None,
        "source_bucket": "bucket",
        "source_key": "claims/incoming/x.json",
        "source_version_id": "v",
        "ingestion_context": INGESTED,
        "dispatch_context": DISPATCHED,
    }
    return invoke("processor", "processing.handler.handler", queue_event(json.dumps(message)))


@pytest.fixture(params=["reconciler", "dispatcher", "worker"])
def run(request):
    return request.getfixturevalue(request.param)


def test_every_span_continues_the_lambda_trace(run):
    assert "RETURNED" in run.output
    assert {s.trace_id.hex() for s in run.spans} == {TRACE}
    ids = {s.span_id for s in run.spans}
    roots = [s for s in run.spans if s.parent_span_id not in ids]
    assert [s.parent_span_id.hex() for s in roots] == ["1234567890abcdef"]


def test_only_one_library_is_active(run):
    assert "XRAY_SDK False" in run.output
    clients = [s for s in run.spans if s.kind in (3, 4)]
    assert len(clients) == len(run.calls)  # one span per AWS call: nothing is recorded twice


def test_aws_calls_carry_their_own_span(run):
    ids = {s.span_id.hex() for s in run.spans}
    assert run.calls
    for _, header, _ in run.calls:
        fields = dict(p.split("=", 1) for p in header.split(";"))
        assert fields["Root"] == f"1-{TRACE[:8]}-{TRACE[8:]}"
        assert fields["Parent"] in ids  # not the function's own position
        assert fields["Lineage"] == "1:abc:0"


def test_no_access_key_in_spans(run):
    assert "TESTKEYID" not in str(run.spans)


def test_dispatcher_links_back_and_sends_its_position(dispatcher):
    job = dispatcher.span("dispatch_job")
    [link] = job.links
    assert f"00-{link.trace_id.hex()}-{link.span_id.hex()}-01" == INGESTED
    assert link.attributes[0].value.string_value == "ingested_by"
    [body] = [b for operation, _, b in dispatcher.calls if operation == "SendMessage"]
    message = json.loads(body["MessageBody"])
    assert message["ingestion_context"] == INGESTED
    publish = dispatcher.span("publish_job")
    assert message["dispatch_context"] == f"00-{TRACE}-{publish.span_id.hex()}-01"
    assert publish.parent_span_id == job.span_id


def test_worker_links_to_both_earlier_traces(worker):
    links = {
        link.attributes[0].value.string_value: f"00-{link.trace_id.hex()}-{link.span_id.hex()}-01"
        for link in worker.span("process_job").links
    }
    assert links == {"ingested_by": INGESTED, "dispatched_by": DISPATCHED}


def test_annotations_are_searchable(worker):
    found = attributes(worker.span("process_job"))
    assert found["correlation_id"].string_value == "job-1"
    indexed = [v.string_value for v in found["aws.xray.annotations"].array_value.values]
    assert indexed == ["correlation_id", "job_id"]


@pytest.mark.parametrize(
    ("suffix", "handler"),
    [
        ("reconciler", "reconciler.handler.handler"),  # fast start
        ("processor", "processing.handler.handler"),  # full library
    ],
)
def test_errors_keep_their_type_but_not_their_text(suffix, handler):
    run = invoke(suffix, handler, {"Records": "SECRET"}, missing=["TABLE_NAME"])
    [root] = [s for s in run.spans if s.kind == 2]
    assert "RAISED" in run.output
    assert root.status.code == 2
    assert attributes(root)["error.type"].string_value
    assert not root.events
    assert "SECRET" not in str(run.spans)
    assert "TABLE_NAME" not in str(root)


def test_fast_start_is_only_used_where_links_are_not_needed():
    config = EnvConfig("test", 14)
    for suffix in ("ingestion", "dispatcher", "processor", "reconciler"):
        fast = tracing_environment(config, suffix)["OTEL_AWS_LAMBDA_FAST_START"] == "true"
        assert fast is (suffix not in NEEDS_LINKS)


@pytest.mark.parametrize("header", [None, "", "Root=1-1-2", "Root=1-5e1b4151-5ac6c58dc39a6b6b;x=1"])
def test_bad_headers_give_no_context(header):
    assert context_from_header(header) is None


def test_contexts_convert_and_reject_zero_ids():
    assert context_from_header(HEADER) == f"00-{TRACE}-1234567890abcdef-01"
    assert parse_context(INGESTED) == (int("22222222" + "b" * 24, 16), int("2" * 16, 16), 1)
    assert parse_context(f"00-{'0' * 32}-{'2' * 16}-01") is None
    assert parse_context("nonsense") is None


def test_trace_tree_nests_spans_and_shows_links():
    def span(id_, parent, name, start, **extra):
        resource = {"attributes": {"telemetry.sdk.name": "opentelemetry"}}
        times = {"startTimeUnixNano": start, "durationNano": 2_000_000}
        return {"spanId": id_, "parentSpanId": parent, "name": name, "resource": resource} | (
            times | extra
        )

    links = [{"traceId": "abcdef0123", "attributes": {"relation": "ingested_by"}}]
    unfinished = span("a", None, "root", 1) | {"durationNano": None, "startTimeUnixNano": None}
    spans = [span("b", "a", "child", 2, links=links), span("a", None, "root", 1), unfinished]
    assert tree(spans) == [
        "root  [otel] 2 ms",
        "  child  [otel] 2 ms  -> ingested_by:abcdef01",
    ]


def test_latency_report_separates_cold_runs():
    cold = {"durationMs": 900.0, "initDurationMs": 700.0, "maxMemoryUsedMB": 120}
    warm = {"durationMs": 80.0, "maxMemoryUsedMB": 110}
    report = summarize([cold, warm, warm])
    assert (report["warm_runs"], report["warm_p50_ms"], report["cold_init_ms"]) == (2, 80, 700)
    assert summarize([])["warm_p50_ms"] is None
