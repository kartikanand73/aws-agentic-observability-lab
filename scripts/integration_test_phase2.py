"""Phase 2 end-to-end checks against the deployed stack. Takes about 15 minutes.

uv run python -m scripts.integration_test_phase2 [--evidence evidence.json]

Uploads the sample claims, then waits for the real five-minute schedule. It also writes four
synthetic jobs straight to the table to stage faults: an abandoned dispatch, an abandoned
worker, a contested claim, and a job whose source file version does not exist.
"""

import json
import sys
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

from scripts._common import ROOT, connect, outputs, parser
from scripts.integration_test import check, log_entries, poll, results

sys.path.insert(0, str(ROOT / "src"))
from shared.correlation import correlation_id_for_object  # noqa: E402
from shared.job_store import JobStore  # noqa: E402
from shared.lifecycle import JobStatus  # noqa: E402

TIMINGS = ("scheduling_wait_ms", "queue_wait_ms", "processing_ms", "end_to_end_ms")


def main() -> None:
    cli = parser("Phase 2 integration tests")
    cli.add_argument("--evidence", type=Path, help="write raw results to this JSON file")
    args = cli.parse_args()
    session, account = connect(args)
    out = outputs(session, args.env)
    s3, sqs, logs = session.client("s3"), session.client("sqs"), session.client("logs")
    table = session.resource("dynamodb").Table(out["TableName"])
    bucket, run_id = out["BucketName"], uuid.uuid4().hex[:8]
    started = datetime.now(UTC)
    start_ms = int(started.timestamp() * 1000) - 5000
    groups = [
        out["LogGroupName"],
        f"/aws/lambda/{out['DispatcherFunctionName']}",
        f"/aws/lambda/{out['ProcessorFunctionName']}",
    ]
    print(f"Run {run_id}\n", flush=True)

    def job(job_id: str) -> dict[str, Any]:
        item: dict[str, Any] = table.get_item(Key={"job_id": job_id}, ConsistentRead=True).get(
            "Item", {}
        )
        return item

    def search(group: str, pattern: str) -> list[dict[str, Any]]:
        pages = logs.get_paginator("filter_log_events").paginate(
            logGroupName=group, startTime=start_ms, filterPattern=pattern
        )
        return [e for page in pages for e in log_entries(page["events"])]

    def history(job_id: str) -> list[dict[str, Any]]:
        found = [e for g in groups for e in search(g, f'{{ $.job_id = "{job_id}" }}')]
        return sorted(found, key=lambda e: str(e["timestamp"]))

    # Setup: ten uploads through ingestion
    uploads: dict[str, str] = {}
    for path in sorted((ROOT / "data" / "claims").glob("*.json")):
        key = f"claims/incoming/p2-{run_id}/{path.name}"
        version = s3.put_object(Bucket=bucket, Key=key, Body=path.read_bytes())["VersionId"]
        uploads[path.name] = correlation_id_for_object(bucket, key, version)
    valid = {n: j for n, j in uploads.items() if "invalid" not in n}
    rejected = {n: j for n, j in uploads.items() if "invalid" in n}
    check("ten claims ingested", bool(poll(lambda: all(job(j) for j in uploads.values()), 120)))

    # Setup: staged faults, copied from a real job
    source = job(uploads["01-professional-office-visit.json"])
    keep = {
        k: source[k]
        for k in ("environment", "source_bucket", "source_key", "source_version_id",
                  "content_sha256", "event_time", "created_at", "trace_id", "claim_id")
        if k in source
    }  # fmt: skip
    past = int(time.time()) - 60

    def stage(name: str, **values: Any) -> str:
        job_id = str(uuid.uuid4())
        item = keep | {"job_id": job_id, "correlation_id": job_id, "test_case": name}
        table.put_item(Item=item | values, ConditionExpression="attribute_not_exists(job_id)")
        return job_id

    abandoned = {"lease_token": "crashed", "lease_expires_at": past}
    dead_dispatch = stage("abandoned_dispatch", status="DISPATCHING", **abandoned)
    dead_worker = stage("abandoned_worker", status="PROCESSING", processing_attempts=1, **abandoned)
    broken = stage("missing_source", status="INGESTED", source_version_id="does-not-exist")

    # Eight clients race for one job on the real table
    contested = stage("concurrent_claims", status="QUEUED", lease_expires_at=past + 3600)
    stores = [JobStore(session.resource("dynamodb").Table(out["TableName"])) for _ in range(8)]

    def race(number: int) -> bool:
        return (
            stores[number]
            .transition(
                contested,
                JobStatus.PROCESSING,
                token=f"racer-{number}",
                sources=[JobStatus.QUEUED],
                expired_sources=[JobStatus.PROCESSING],
                lease_seconds=5,  # then abandoned, so the dispatcher has to recover it
            )
            .applied
        )

    with ThreadPoolExecutor(8) as pool:
        wins = list(pool.map(race, range(8)))
    check("eight simultaneous claims had exactly one winner", sum(wins) == 1)

    # 1. The real schedule completes everything
    print("Waiting for the five-minute schedule...", flush=True)
    waiting = [*valid.values(), dead_dispatch, dead_worker, contested]
    done = poll(lambda: all(job(j)["status"] == "COMPLETED" for j in waiting), 480, 5)
    check("schedule completed all seven valid claims", all(
        job(j)["status"] == "COMPLETED" for j in valid.values()))  # fmt: skip
    check("abandoned dispatch and worker leases were recovered", bool(done))
    check("rejected claims were left alone", all(
        job(j)["status"] == "REJECTED" and "dispatch_attempts" not in job(j)
        for j in rejected.values()))  # fmt: skip

    # 2. Results are right
    correct = True
    for name, job_id in valid.items():
        claim = json.loads((ROOT / "data" / "claims" / name).read_text(encoding="utf-8"))
        result = job(job_id).get("processing_result", {})
        total = sum(Decimal(line["charge_amount"]) for line in claim["lines"])
        correct &= result.get("total_charge_amount") == total
        correct &= result.get("line_count") == len(claim["lines"])
        correct &= result.get("claim_type") == claim["claim_type"]
        correct &= result.get("exceeds_threshold") == (total > result.get("review_threshold", 0))
    check("totals, line counts, types and threshold flags are correct", correct)

    # 3. A duplicate message changes nothing
    example = uploads["03-institutional-inpatient.json"]
    before = job(example)
    body = {
        "job_id": example,
        "correlation_id": example,
        "ingestion_trace_id": before.get("trace_id"),
        "dispatch_trace_id": before.get("dispatch_trace_id"),
        **{k: before[k] for k in ("source_bucket", "source_key", "source_version_id")},
    }
    for _ in range(2):
        sqs.send_message(QueueUrl=out["ProcessingQueueUrl"], MessageBody=json.dumps(body))

    def duplicates() -> bool:
        return sum(e["message"] == "duplicate_delivery" for e in history(example)) >= 2

    check("two duplicate messages were recognized", bool(poll(duplicates, 120, 5)))
    check("duplicates left the result unchanged", job(example) == before)

    # 4. One correlation ID, three functions, three traces
    lines = history(example)
    services = {str(e["service"]) for e in lines}
    check("correlation ID appears in all three functions", len(services) == 3)
    traces = {k: before.get(k) for k in ("trace_id", "dispatch_trace_id", "processing_trace_id")}
    check("job records a trace ID for each function", all(traces.values()))
    ingestion = traces["trace_id"]
    check(
        "ingestion trace ID is on every job log line",
        all(e.get("ingestion_trace_id") == ingestion for e in lines),
    )

    # 5. A job that keeps failing ends FAILED and in the DLQ
    print("Waiting for five failed attempts, about 9 minutes...", flush=True)
    poll(lambda: job(broken)["status"] == "FAILED", 900, 10)
    check(
        "repeated failure ended in FAILED",
        job(broken).get("failure_code") == "receive_attempts_exhausted",
    )
    dead: list[Any] = []

    def dead_letter() -> bool:
        batch = sqs.receive_message(
            QueueUrl=out["ProcessingDlqUrl"], MaxNumberOfMessages=10, WaitTimeSeconds=20,
            VisibilityTimeout=30,
        ).get("Messages", [])  # fmt: skip
        dead.extend(m for m in batch if broken in m["Body"])
        return bool(dead)

    check("its message reached the processing DLQ", bool(poll(dead_letter, 300, 5)))
    for message in dead:
        sqs.delete_message(QueueUrl=out["ProcessingDlqUrl"], ReceiptHandle=message["ReceiptHandle"])

    # 6. No claim content in any log group
    leaks = 0
    for name in uploads:
        claim = json.loads((ROOT / "data" / "claims" / name).read_text(encoding="utf-8"))
        for secret in (claim["member_id"], claim["provider"]["npi"]):
            leaks += sum(len(search(group, f'"{secret}"')) for group in groups)
    check("no member or provider IDs in the logs", leaks == 0)

    print(f"\n{sum(results)}/{len(results)} checks passed")
    print(f"Example correlation ID: {example}")
    if args.evidence:
        timings = {}
        for name, job_id in valid.items():
            entries = history(job_id)
            timings[name] = {k: next((e[k] for e in entries if k in e), None) for k in TIMINGS}
        evidence = {
            "run_id": run_id,
            "started": started.isoformat(),
            "minutes": round((datetime.now(UTC) - started) / timedelta(minutes=1), 1),
            "passed": sum(results),
            "total": len(results),
            "example_job": before,
            "example_logs": lines,
            "timings": timings,
            "recovered": {n: history(j) for n, j in
                          (("dispatch", dead_dispatch), ("worker", dead_worker))},
            "failed_job": {"job": job(broken), "logs": history(broken)},
        }  # fmt: skip
        text = json.dumps(evidence, default=str, indent=1).replace(account, "<account>")
        args.evidence.write_text(text, encoding="utf-8")
    sys.exit(0 if all(results) else 1)


if __name__ == "__main__":
    main()
