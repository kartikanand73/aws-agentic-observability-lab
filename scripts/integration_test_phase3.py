"""Phase 3 end-to-end checks: the deployed worker calls the deployed agent.

uv run python -m scripts.integration_test_phase3 [--rounds 3] [--evidence evidence.json]

Waits for the real schedule. Each valid claim costs a fraction of a cent in model calls.
"""

import json
import sys
import time
import uuid
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

from scripts._common import ROOT, connect, outputs, parser
from scripts.integration_test import check, log_entries, poll, results

sys.path.insert(0, str(ROOT / "src"))
from shared.correlation import correlation_id_for_object  # noqa: E402

TOOLS = {"read_claim", "analyze_claim", "check_policy_rules"}
EXPECT_REVIEW = ("03-institutional-inpatient.json", "06-zero-charge-preventive.json")


def main() -> None:
    cli = parser("Phase 3 integration tests")
    cli.add_argument("--rounds", type=int, default=1, help="how often to send each claim")
    cli.add_argument("--evidence", type=Path)
    args = cli.parse_args()
    session, account = connect(args)
    out = outputs(session, args.env)
    s3, sqs, logs = session.client("s3"), session.client("sqs"), session.client("logs")
    table = session.resource("dynamodb").Table(out["TableName"])
    bucket, run_id = out["BucketName"], uuid.uuid4().hex[:8]
    start_ms = int(time.time() * 1000) - 5000
    worker_group = f"/aws/lambda/{out['ProcessorFunctionName']}"
    groups = [out["LogGroupName"], f"/aws/lambda/{out['DispatcherFunctionName']}", worker_group]
    agent_group = out["AgentLogGroupName"]
    print(f"Run {run_id}\n", flush=True)

    def job(job_id: str) -> dict[str, Any]:
        item: dict[str, Any] = table.get_item(Key={"job_id": job_id}, ConsistentRead=True).get(
            "Item", {}
        )
        return item

    def raw(group: str, pattern: str) -> list[str]:
        pages = logs.get_paginator("filter_log_events").paginate(
            logGroupName=group, startTime=start_ms, filterPattern=pattern
        )
        return [str(e["message"]) for page in pages for e in page["events"]]

    def search(group: str, pattern: str) -> list[dict[str, Any]]:
        return log_entries([{"message": m} for m in raw(group, pattern)])

    uploads: list[tuple[str, str]] = []
    for round_ in range(args.rounds):
        for path in sorted((ROOT / "data" / "claims").glob("*.json")):
            key = f"claims/incoming/p3-{run_id}/{round_}/{path.name}"
            version = s3.put_object(Bucket=bucket, Key=key, Body=path.read_bytes())["VersionId"]
            uploads.append((path.name, correlation_id_for_object(bucket, key, version)))
    valid = [(n, j) for n, j in uploads if "invalid" not in n]
    print("Waiting for the five-minute schedule...", flush=True)
    done = poll(lambda: all(job(j).get("status") == "COMPLETED" for _, j in valid), 900, 5)
    check(f"all {len(valid)} valid claims completed", bool(done))
    if not done:
        print({n: job(j).get("status") for n, j in valid})
        sys.exit(1)
    items = {j: job(j) for _, j in valid}
    answers = {j: i["processing_result"].get("agent", {}) for j, i in items.items()}

    check("rejected claims never reached the agent", all(
        job(j)["status"] == "REJECTED" for n, j in uploads if "invalid" in n))  # fmt: skip
    check("the agent analyzed every claim", all(
        i["processing_result"]["analyzer"] == "agentcore" for i in items.values()))  # fmt: skip
    check("every answer used all three tools", all(
        set(a["tools_used"]) == TOOLS for a in answers.values()))  # fmt: skip
    correct = True
    for name, job_id in valid:
        claim = json.loads((ROOT / "data" / "claims" / name).read_text(encoding="utf-8"))
        total = sum(Decimal(line["charge_amount"]) for line in claim["lines"])
        correct &= items[job_id]["processing_result"]["total_charge_amount"] == total
        correct &= answers[job_id]["needs_investigation"] == (name in EXPECT_REVIEW)
    check("totals are exact and the right claims were flagged", correct)
    banned = ("approved", "denied", "covered", "payable")
    words = [w for a in answers.values() for w in banned if w in a["summary"].lower()]
    check("no summary reads like a coverage decision", not words, ", ".join(words))

    # One trace from worker to model
    example = next(j for n, j in valid if n == "03-institutional-inpatient.json")
    record = items[example]
    result = record["processing_result"]
    trace_id = record["processing_trace_id"]
    check("the agent continued the worker's trace", result.get("agent_trace_id") == trace_id)
    hex_id = trace_id[2:].replace("-", "")

    def spans() -> list[dict[str, Any]]:
        found = search("aws/spans", f'{{ $.traceId = "{hex_id}" }}')
        named = {s.get("name", "") for s in found}
        return found if any("execute_tool" in n for n in named) and "process_job" in named else []

    tree = poll(spans, 180, 10) or []
    names = {str(s.get("name")) for s in tree}
    check("one trace shows the worker, the agent and its tools", all(
        any(t in n for n in names) for t in ("process_job", "invoke_agent", *TOOLS)))  # fmt: skip

    def agent_lines() -> list[dict[str, Any]]:
        return search(agent_group, f'{{ $.correlation_id = "{example}" }}')

    lines = poll(lambda: len(agent_lines()) >= 5 and agent_lines(), 120, 10) or []
    check("the agent's own logs carry the correlation ID", len(lines) >= 5)
    check("the agent's logs carry the same trace ID", bool(lines) and all(
        line.get("trace_id") == trace_id for line in lines))  # fmt: skip

    # A duplicate must not pay for a second agent call
    body = {
        "job_id": example,
        "correlation_id": example,
        "ingestion_trace_id": record.get("trace_id"),
        "dispatch_trace_id": record.get("dispatch_trace_id"),
        **{k: record[k] for k in ("source_bucket", "source_key", "source_version_id")},
    }
    sqs.send_message(QueueUrl=out["ProcessingQueueUrl"], MessageBody=json.dumps(body))
    pattern = f'{{ $.correlation_id = "{example}" && $.event = "duplicate_delivery" }}'
    seen = poll(lambda: search(worker_group, pattern), 120, 5)
    starts = [line for line in agent_lines() if line["event"] == "agent_started"]
    check("a duplicate did not call the agent again", bool(seen) and len(starts) == 1)

    # Privacy, in every log group and in the traces
    leaks: list[str] = []
    for name in {n for n, _ in valid}:
        claim = json.loads((ROOT / "data" / "claims" / name).read_text(encoding="utf-8"))
        secrets = (claim["member_id"], claim["provider"]["npi"], claim["provider"]["name"])
        for secret in secrets:
            for group in (*groups, agent_group, "aws/spans"):
                leaks += [f"{group}: {secret}" for _ in raw(group, f'"{secret}"')]
    check("no member or provider details in logs or traces", not leaks, "; ".join(leaks[:3]))
    text = [str(answers[example]["summary"])[:40]]
    exposed = [g for g in (*groups, agent_group, "aws/spans") for t in text if raw(g, f'"{t}"')]
    check("the model's words are not in logs or traces", not exposed, ", ".join(exposed))

    print(f"\n{sum(results)}/{len(results)} checks passed")
    print(f"Example correlation ID: {example}\nExample trace ID: {trace_id}")
    if args.evidence:
        accepted = search(worker_group, '{ $.event = "job_completed" }')
        evidence = {
            "run_id": run_id,
            "at": datetime.now(UTC).isoformat(),
            "passed": sum(results),
            "total": len(results),
            "example": record,
            "agent_logs": lines,
            "worker_logs": search(worker_group, f'{{ $.correlation_id = "{example}" }}'),
            "spans": [
                {
                    "name": s.get("name"),
                    "service": s.get("resource", {}).get("attributes", {}).get("service.name"),
                    "id": s.get("spanId"),
                    "parent": s.get("parentSpanId"),
                    "start": s.get("startTimeUnixNano"),
                    "ms": round(s["durationNano"] / 1e6, 1),
                }
                for s in tree
                if s.get("durationNano")
            ],
            "jobs": [
                {
                    "file": n,
                    "tokens": [answers[j]["input_tokens"], answers[j]["output_tokens"]],
                    "summary": answers[j]["summary"],
                    "items": answers[j]["investigation_items"],
                    "processing_ms": next(
                        (e["processing_ms"] for e in accepted if e["job_id"] == j), None
                    ),
                }
                for n, j in valid
            ],
        }
        dump = json.dumps(evidence, default=str, indent=1).replace(account, "<account>")
        args.evidence.write_text(dump, encoding="utf-8")
    sys.exit(0 if all(results) else 1)


if __name__ == "__main__":
    main()
