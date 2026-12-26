"""End-to-end checks against the deployed stack.

uv run python -m scripts.integration_test [--skip-dlq]

Needs credentials that can use the stack's bucket, table and queues, and read its logs and
traces. Test objects and jobs stay in the environment until teardown.
"""

import json
import sys
import time
import urllib.error
import urllib.request
import uuid
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any

from botocore.exceptions import ClientError

from scripts._common import REGION, ROOT, connect, outputs, parser

sys.path.insert(0, str(ROOT / "src"))
from shared.correlation import correlation_id_for_object  # noqa: E402

results: list[bool] = []


def check(name: str, passed: bool, detail: str = "") -> None:
    results.append(passed)
    print(
        f"[{'PASS' if passed else 'FAIL'}] {name}" + (f": {detail}" if detail else ""), flush=True
    )


def poll(probe: Callable[[], Any], timeout: int, interval: int = 3) -> Any:
    """Return the first truthy probe result, or the last falsy one at the deadline."""
    deadline = time.monotonic() + timeout
    while not (value := probe()) and time.monotonic() < deadline:
        time.sleep(interval)
    return value


def log_entries(events: Any) -> list[dict[str, Any]]:
    """Our log entries, without metric lines, which also carry the correlation ID."""
    entries = [json.loads(e["message"]) for e in events if e["message"].startswith("{")]
    # Spans have an `_aws` field too, so look for the part only metric lines have.
    return [e for e in entries if "CloudWatchMetrics" not in e.get("_aws", {})]


def http_status(url: str) -> int:
    try:
        with urllib.request.urlopen(url, timeout=15) as response:  # noqa: S310
            return int(response.status)
    except urllib.error.HTTPError as error:
        return error.code


def main() -> None:
    cli = parser("Integration tests for the deployed stack")
    cli.add_argument("--skip-dlq", action="store_true", help="skip the slow dead-letter check")
    args = cli.parse_args()
    session, _ = connect(args)
    out = outputs(session, args.env)
    bucket, queue_url = out["BucketName"], out["QueueUrl"]
    s3, sqs = session.client("s3"), session.client("sqs")
    logs, xray = session.client("logs"), session.client("xray")
    table = session.resource("dynamodb").Table(out["TableName"])
    run_id = uuid.uuid4().hex[:8]
    started = datetime.now(UTC) - timedelta(minutes=1)
    print(f"Run {run_id}\n")

    def job(job_id: str) -> dict[str, Any] | None:
        return table.get_item(Key={"job_id": job_id}, ConsistentRead=True).get("Item")

    def log_events(correlation_id: str) -> list[dict[str, Any]]:
        pages = logs.get_paginator("filter_log_events").paginate(
            logGroupName=out["LogGroupName"],
            startTime=int(started.timestamp() * 1000),
            filterPattern=f'{{ $.correlation_id = "{correlation_id}" }}',
        )
        return [e for page in pages for e in log_entries(page["events"])]

    # 1. Ten uploads through the full path
    uploads: dict[str, tuple[str, str, str, int]] = {}
    for path in sorted((ROOT / "data" / "claims").glob("*.json")):
        key, body = f"claims/incoming/it-{run_id}/{path.name}", path.read_bytes()
        version = s3.put_object(Bucket=bucket, Key=key, Body=body)["VersionId"]
        job_id = correlation_id_for_object(bucket, key, version)
        uploads[path.name] = (job_id, key, version, len(body))
    found = poll(
        lambda: (j := {n: job(u[0]) for n, u in uploads.items()}) and all(j.values()) and j, 120
    )
    if not found:
        check("ten uploads create ten jobs", False, "timed out")
        sys.exit(1)
    check("ten uploads create ten jobs", True)
    check(
        "seven valid claims ingested, three invalid rejected",
        all((j["status"] == "REJECTED") == ("invalid" in n) for n, j in found.items()),
    )

    # 2. Replaying the same object event creates nothing
    job_id, key, version, size = uploads["01-professional-office-visit.json"]
    before = job(job_id)
    replay = {
        "id": f"replay-{run_id}",
        "source": "aws.s3",
        "detail-type": "Object Created",
        "time": datetime.now(UTC).isoformat(),
        "detail": {
            "bucket": {"name": bucket},
            "object": {"key": key, "version-id": version, "size": size},
        },
    }
    malformed = {"run": run_id, "malformed": True}
    entries: list[Any] = [{"Id": f"r{i}", "MessageBody": json.dumps(replay)} for i in range(2)]
    if not args.skip_dlq:
        entries.append({"Id": "bad", "MessageBody": json.dumps(malformed)})
    sent = sqs.send_message_batch(QueueUrl=queue_url, Entries=entries)
    if sent.get("Failed"):
        sys.exit(f"Could not send test messages: {sent['Failed']}")

    def duplicates() -> bool:
        return sum(e["message"] == "duplicate_event" for e in log_events(job_id)) >= 2

    check("two replayed events logged as duplicates", poll(duplicates, 120, 5))
    # The Phase 2 scheduler may move the job on meanwhile, so compare what ingestion wrote.
    ingested = ("created_at", "event_id", "sqs_message_id", "trace_id", "content_sha256")
    after = job(job_id)
    check(
        "replays left the original job unchanged",
        before is not None and after is not None and all(before[k] == after[k] for k in ingested),
    )

    # 3. One correlation ID across logs, DynamoDB and X-Ray
    messages = {e["message"] for e in log_events(job_id)}
    check(
        "correlation ID links logs to the job", {"ingestion_started", "claim_ingested"} <= messages
    )

    # With CloudWatch Transaction Search on, every span goes to the aws/spans log group and the
    # X-Ray API returns only the indexed share (1% by default), so look where traces are stored.
    spans_in_logs = xray.get_trace_segment_destination().get("Destination") == "CloudWatchLogs"

    def traces() -> list[Any]:
        found_traces: list[Any] = []
        for upload in uploads.values():
            if spans_in_logs:
                pages = logs.get_paginator("filter_log_events").paginate(
                    logGroupName="aws/spans",
                    startTime=int(started.timestamp() * 1000),
                    filterPattern=f'{{ $.attributes.correlation_id = "{upload[0]}" }}',
                )
                found_traces += [e for page in pages for e in page["events"]]
            else:
                found_traces += xray.get_trace_summaries(
                    StartTime=started,
                    EndTime=datetime.now(UTC),
                    FilterExpression=f'annotation.correlation_id = "{upload[0]}"',
                )["TraceSummaries"]
            if found_traces:
                break
        return found_traces

    # Traces are sampled, so an individual claim may have none; one of ten is enough.
    store = "Transaction Search" if spans_in_logs else "X-Ray"
    check(f"{store} holds a trace with a correlation ID", bool(poll(traces, 120, 10)))

    # 4. Private access
    url = f"{bucket}.s3.{REGION}.amazonaws.com/{key}"
    check("anonymous HTTPS read is refused", http_status(f"https://{url}") == 403)
    plain = session.client("s3", endpoint_url=f"http://s3.{REGION}.amazonaws.com")
    try:
        plain.get_object(Bucket=bucket, Key=key)
        refused = False
    except ClientError as error:
        refused = error.response["Error"]["Code"] == "AccessDenied"
    check("authenticated plain-HTTP read is refused", refused)

    # 5. The malformed message, and only it, reaches the DLQ
    if not args.skip_dlq:
        print("Waiting for five receives, about 8 minutes...", flush=True)

        def dead_letter() -> list[Any]:
            batch = sqs.receive_message(
                QueueUrl=out["DlqUrl"], MaxNumberOfMessages=10, WaitTimeSeconds=20,
                VisibilityTimeout=30,
            ).get("Messages", [])  # fmt: skip
            return [m for m in batch if run_id in m["Body"]]

        dead = poll(dead_letter, 900, 5)
        check(
            "only the malformed message reached the DLQ",
            [json.loads(m["Body"]) for m in dead] == [malformed],
        )
        for message in dead:
            sqs.delete_message(QueueUrl=out["DlqUrl"], ReceiptHandle=message["ReceiptHandle"])

    print(f"\n{sum(results)}/{len(results)} checks passed")
    print(f"Example correlation ID: {job_id}")
    sys.exit(0 if all(results) else 1)


if __name__ == "__main__":
    main()
