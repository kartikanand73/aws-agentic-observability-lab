"""Set off alarms that the failure experiments don't reach.

uv run python -m scripts.alarm_tests --evidence alarms.json

Takes about 30 minutes and makes no agent calls. For part of the run it pauses the reconciler's
schedule and stops the ingestion function from reading its queue. Uploads made in that time wait and
are processed afterwards. Everything is restored even if the script fails.
"""

import contextlib
import json
import sys
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path

from scripts._common import ROOT, connect, outputs, parser
from scripts.failure_experiments import delete_matching, inbox, set_schedule
from scripts.integration_test import check, poll, results

INVALID = "08-invalid-missing-claim-id.json"  # rejected by ingestion, so the agent never sees it
CAUSES = {
    "ingestion-errors": "The function was called with an event it can't read",
    "events-dlq-not-empty": "A test message was put in the queue; EventBridge itself did not fail",
    "ingestion-queue-age": "The function stopped reading its queue for over five minutes",
    "reconciler-not-running": "Its schedule was paused",
}


def main() -> None:
    cli = parser("Alarm tests")
    cli.add_argument("--evidence", type=Path, required=True)
    args = cli.parse_args()
    session, account = connect(args)
    out = outputs(session, args.env)
    prefix, run_id = f"ai-obs-{args.env}", uuid.uuid4().hex[:8]
    sqs, functions = session.client("sqs"), session.client("lambda")
    cloudwatch = session.client("cloudwatch")
    print(f"Run {run_id}", flush=True)

    def states() -> dict[str, str]:
        names = [f"{prefix}-{n}" for n in CAUSES]
        found = cloudwatch.describe_alarms(AlarmNames=names)["MetricAlarms"]
        return {a["AlarmName"].removeprefix(f"{prefix}-"): str(a["StateValue"]) for a in found}

    if set(states().values()) != {"OK"}:
        sys.exit(f"Some alarms are not OK, so this test can't measure anything: {states()}")
    [mapping] = functions.list_event_source_mappings(FunctionName=out["FunctionName"])[
        "EventSourceMappings"
    ]

    def reading(enabled: bool) -> None:
        functions.update_event_source_mapping(UUID=mapping["UUID"], Enabled=enabled)
        wanted = "Enabled" if enabled else "Disabled"
        poll(
            lambda: functions.get_event_source_mapping(UUID=mapping["UUID"])["State"] == wanted,
            180,
        )

    begun: dict[str, float] = {}
    took: dict[str, dict[str, float]] = {}

    def watch(name: str, state: str, minutes: int) -> bool:
        reached = bool(poll(lambda: states()[name] == state, minutes * 60, 10))
        elapsed = round((time.time() - begun[name]) / 60, 1)
        took.setdefault(name, {})[state] = elapsed
        print(f"  {name}: {state if reached else 'NOT ' + state} after {elapsed} min", flush=True)
        return reached

    with inbox(session, prefix, out["AlertTopicArn"], run_id) as notifications:
        with contextlib.ExitStack() as cleanup:
            schedule = f"{prefix}-reconcile"
            cleanup.callback(set_schedule, session, schedule, "ENABLED")
            set_schedule(session, schedule, "DISABLED")
            begun["reconciler-not-running"] = time.time()

            cleanup.callback(reading, True)
            reading(False)
            key = f"claims/incoming/alarm-test/{run_id}-{INVALID}"
            body = (ROOT / "data" / "claims" / INVALID).read_bytes()
            session.client("s3").put_object(Bucket=out["BucketName"], Key=key, Body=body)
            begun["ingestion-queue-age"] = time.time()

            functions.invoke(FunctionName=out["FunctionName"], Payload=b'{"alarm": "test"}')
            begun["ingestion-errors"] = time.time()
            message = json.dumps({"run": run_id, "test": "alarm"})
            sqs.send_message(QueueUrl=out["EventsDlqUrl"], MessageBody=message)
            begun["events-dlq-not-empty"] = time.time()

            order = ("events-dlq-not-empty", "ingestion-errors", "ingestion-queue-age",
                     "reconciler-not-running")  # fmt: skip
            fired = {name: watch(name, "ALARM", 25) for name in order}
        print("Restored the schedule and the queue", flush=True)
        delete_matching(sqs, out["EventsDlqUrl"], run_id)
        cleared = {name: watch(name, "OK", 25) for name in order}
        time.sleep(60)
        received = [n for n in notifications() if n["alarm"].removeprefix(f"{prefix}-") in CAUSES]

    print()
    for name in order:
        told = {n["state"] for n in received if n["alarm"] == f"{prefix}-{name}"}
        check(
            f"{name}: fired, cleared, and SNS delivered both",
            fired[name] and cleared[name] and {"ALARM", "OK"} <= told,
            f"fired after {took[name]['ALARM']} min",
        )
    evidence = {
        "run_id": run_id,
        "at": datetime.now(UTC).isoformat(),
        "causes": CAUSES,
        "minutes": took,
        "notifications": received,
    }
    dump = json.dumps(evidence, indent=2, default=str).replace(account, "<account>")
    args.evidence.write_text(dump, encoding="utf-8")
    sys.exit(0 if all(results) else 1)


if __name__ == "__main__":
    main()
