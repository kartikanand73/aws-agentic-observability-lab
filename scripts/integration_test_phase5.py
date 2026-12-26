"""Live checks for Phase 5: audit history, verified answers, and finding a lost upload.

uv run python -m scripts.integration_test_phase5 --evidence phase5.json

Takes about 35 minutes and makes two agent calls. To lose an upload for real, it switches off the
EventBridge rule for about two minutes and restores it even if the script fails. Don't upload other
claims during that time.
"""

import json
import sys
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from boto3.dynamodb.conditions import Key

from scripts._common import ROOT, connect, outputs, parser
from scripts.failure_experiments import inbox
from scripts.integration_test import check, log_entries, poll, results
from scripts.recover_missing import recover

from reconciler.intake import IntakeChecker, IntakeSettings  # isort: skip
from shared.correlation import correlation_id_for_object  # isort: skip
from shared.structured_logging import get_logger  # isort: skip

CLAIM = "02-professional-multi-line.json"
NORMAL_PATH = ["INGESTED", "DISPATCHING", "QUEUED", "PROCESSING", "COMPLETED"]


def main() -> None:
    cli = parser("Phase 5 integration tests")
    cli.add_argument("--evidence", type=Path)
    args = cli.parse_args()
    session, _ = connect(args)
    out = outputs(session, args.env)
    prefix, bucket, run_id = f"ai-obs-{args.env}", out["BucketName"], uuid.uuid4().hex[:8]
    s3, sqs = session.client("s3"), session.client("sqs")
    logs, events = session.client("logs"), session.client("events")
    cloudwatch, database = session.client("cloudwatch"), session.resource("dynamodb")
    table, audit = database.Table(out["TableName"]), database.Table(out["AuditTableName"])
    alarm = f"{prefix}-missing-ingestions"
    started = int(time.time() * 1000)
    times: dict[str, str] = {}
    print(f"Run {run_id}\n", flush=True)

    def mark(name: str) -> None:
        times[name] = datetime.now(UTC).isoformat()
        print(f"  {times[name][11:19]} {name}", flush=True)

    def upload(folder: str) -> str:
        key = f"claims/incoming/{folder}-{run_id}/{CLAIM}"
        body = (ROOT / "data" / "claims" / CLAIM).read_bytes()
        version = s3.put_object(Bucket=bucket, Key=key, Body=body)["VersionId"]
        return correlation_id_for_object(bucket, key, version)

    def job(job_id: str) -> dict[str, Any]:
        response: Any = table.get_item(Key={"job_id": job_id}, ConsistentRead=True)
        return dict(response.get("Item", {}))

    def completed(job_id: str) -> bool:
        return job(job_id).get("status") == "COMPLETED"

    def history(job_id: str) -> list[dict[str, Any]]:
        found: Any = audit.query(
            KeyConditionExpression=Key("job_id").eq(job_id), ConsistentRead=True
        )["Items"]
        return list(found)

    def state() -> str:
        found = cloudwatch.describe_alarms(AlarmNames=[alarm])["MetricAlarms"]
        return str(found[0]["StateValue"])

    evidence: dict[str, Any] = {"run_id": run_id, "times": times}
    with inbox(session, prefix, out["AlertTopicArn"], run_id) as read:
        try:
            events.disable_rule(Name=out["RuleName"])
            mark("rule_off")
            time.sleep(60)  # EventBridge needs a moment to apply it
            lost = upload("lost")
            mark("lost_upload")
            time.sleep(60)
        finally:
            events.enable_rule(Name=out["RuleName"])
            mark("rule_on")
        time.sleep(60)
        check("the lost upload has no job", not job(lost))

        normal = upload("p5")
        mark("normal_upload")
        check("a normal claim completes", bool(poll(lambda: completed(normal), 900, 5)))
        item, records = job(normal), history(normal)
        check("its history shows every step", [r["new_state"] for r in records] == NORMAL_PATH)
        check(
            "the job and its history agree",
            [int(r["sequence"]) for r in records] == [1, 2, 3, 4, 5]
            and item.get("audit_sequence") == 5,
        )
        traces = [str(r.get("trace_id")) for r in records]
        check(
            "history names the three separate traces",
            traces[1] == traces[2] and traces[3] == traces[4] and len(set(traces)) == 3,
        )
        claim = json.loads((ROOT / "data" / "claims" / CLAIM).read_text(encoding="utf-8"))
        text = json.dumps(records, default=str)
        private = (claim["claim_id"], claim["member_id"], claim["provider"]["name"])
        check("history holds no claim content", not any(p in text for p in private))
        verified = item.get("processing_result", {}).get("verification", {})
        check(
            "the worker verified facts, rules and tools",
            all(verified.get(k) == "verified" for k in ("facts", "policy_rules", "tool_execution")),
        )

        print("Waiting for the 15-minute grace period and the alarm...", flush=True)
        fired = poll(lambda: state() == "ALARM", 2400, 10)
        mark("alarm")
        check("the missing upload raised an alarm", bool(fired))
        pages = logs.get_paginator("filter_log_events").paginate(
            logGroupName=f"/aws/lambda/{prefix}-reconciler",
            startTime=started,
            filterPattern='{ $.event = "missing_ingestion_detected" }',
        )
        found = [e for page in pages for e in log_entries(page["events"])]
        check("only the lost upload was reported", {e["correlation_id"] for e in found} == {lost})

        checker = IntakeChecker(
            s3, table, bucket, "claims/incoming/", IntakeSettings(900, 168, 100_000),
            lambda: datetime.now(UTC), get_logger(),
        )  # fmt: skip
        missing = checker.find_missing().missing
        recover(sqs, out["QueueUrl"], bucket, [v for v in missing if v.job_id == lost], 1)
        mark("recovered")
        check("the recovered claim completes", bool(poll(lambda: completed(lost), 900, 5)))
        check("its history is complete", [r["new_state"] for r in history(lost)] == NORMAL_PATH)
        check("the alarm clears", bool(poll(lambda: state() == "OK", 1500, 10)))
        mark("alarm_cleared")
        time.sleep(20)
        messages = [m for m in read() if m["alarm"] == alarm]
        check(
            "SNS delivered both messages",
            {"ALARM", "OK"} <= {m["state"] for m in messages},
        )

    print(f"\n{sum(results)}/{len(results)} checks passed\nExample: {normal}")
    if args.evidence:
        evidence |= {
            "passed": sum(results), "total": len(results), "normal": item, "history": records,
            "lost": lost, "lost_history": history(lost), "notifications": messages,
        }  # fmt: skip
        args.evidence.write_text(json.dumps(evidence, indent=2, default=str), encoding="utf-8")
    if not all(results):
        sys.exit(1)


if __name__ == "__main__":
    main()
