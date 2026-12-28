"""Twelve controlled failures in the real dev environment.

uv run python -m scripts.deploy --fault-injection
uv run python -m scripts.failure_experiments --evidence phase4.json
uv run python -m scripts.deploy

Takes about 80 minutes, because it waits for the real retry, lease and alarm timings. It uploads
only synthetic claims and captures what SNS delivers in a temporary queue. It pauses the dispatcher
schedule for part of the run, and restores it even if the script fails.
"""

import contextlib
import json
import sys
import time
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from scripts._common import ROOT, connect, outputs, parser
from scripts.integration_test import check, poll, results
from scripts.replay_job import clear_dead_letter, replay

from shared.correlation import correlation_id_for_object  # isort: skip
from shared.metric_catalog import CATALOG, NAMESPACE  # isort: skip

VALID = "02-professional-multi-line.json"
FAULTS = (
    "publish-failure",
    "worker-timeout",
    "agent-failure",
    "tool-failure",
    "invalid-response",
    "agent-outage",
    "publish-outage",
    "publish-rejected",
    "publish-exhausted",
)
MAX_SENDS = 8
MINUTE = 60


def main() -> None:
    cli = parser("Failure experiments")
    cli.add_argument("--evidence", type=Path, required=True)
    args = cli.parse_args()
    session, account = connect(args)
    out = outputs(session, args.env)
    prefix = f"ai-obs-{args.env}"
    s3, sqs, logs = session.client("s3"), session.client("sqs"), session.client("logs")
    cloudwatch, functions = session.client("cloudwatch"), session.client("lambda")
    table = session.resource("dynamodb").Table(out["TableName"])
    settings = functions.get_function_configuration(FunctionName=out["ProcessorFunctionName"])
    if settings["Environment"]["Variables"].get("FAULT_INJECTION") != "enabled":
        sys.exit("Fault injection is off: deploy with --fault-injection first")
    groups = [
        out["LogGroupName"],
        *[f"/aws/lambda/{prefix}-{n}" for n in ("dispatcher", "processor", "reconciler")],
        out["AgentLogGroupName"],
    ]
    run_id = uuid.uuid4().hex[:8]
    # Start on a minute, so metric periods and log times cover the same data.
    started = datetime.now(UTC).replace(second=0, microsecond=0) + timedelta(minutes=1)
    time.sleep(max(0.0, (started - datetime.now(UTC)).total_seconds()))
    begun = time.monotonic()
    notes: dict[str, Any] = {}

    def say(text: str) -> None:
        print(f"[{(time.monotonic() - begun) / 60:5.1f} min] {text}", flush=True)

    def job(job_id: str) -> dict[str, Any]:
        item: dict[str, Any] = table.get_item(Key={"job_id": job_id}, ConsistentRead=True).get(
            "Item", {}
        )
        return item

    def status(job_id: str) -> str:
        return str(job(job_id).get("status"))

    def upload(folder: str, name: str = VALID) -> str:
        key = f"claims/incoming/{folder}/{run_id}-{name}"
        body = (ROOT / "data" / "claims" / name).read_bytes()
        version = s3.put_object(Bucket=out["BucketName"], Key=key, Body=body)["VersionId"]
        return correlation_id_for_object(out["BucketName"], key, version)

    def alarm_state(name: str) -> str:
        found = cloudwatch.describe_alarms(AlarmNames=[f"{prefix}-{name}"])["MetricAlarms"]
        return str(found[0]["StateValue"])

    def entries(pattern: str) -> list[dict[str, Any]]:
        """Matching log and metric lines from every group, oldest first."""
        found = []
        for group in groups:
            pages = logs.get_paginator("filter_log_events").paginate(
                logGroupName=group, startTime=int(started.timestamp() * 1000), filterPattern=pattern
            )
            found += [
                {"at": e["timestamp"], **json.loads(e["message"])}
                for page in pages
                for e in page["events"]
                if e["message"].startswith("{")
            ]
        return sorted(found, key=lambda e: int(e["at"]))

    def wait(text: str, probe: Any, minutes: int) -> bool:
        say(f"waiting: {text}")
        done = bool(poll(probe, minutes * MINUTE, 10))
        say(("done: " if done else "GAVE UP: ") + text)
        return done

    say(f"Run {run_id}")
    with inbox(session, prefix, out["AlertTopicArn"], run_id) as notifications:
        ids = {"invalid-claim": upload("experiment", "08-invalid-missing-claim-id.json")}
        ids["duplicate-event"] = upload("experiment")
        for name in FAULTS:
            # The exhausted job has the same fault, but starts with one attempt left (below).
            folder = "publish-outage" if name == "publish-exhausted" else name
            ids[name] = upload(f"fault/{folder}")
            time.sleep(1)  # each claim needs its own object version
        original = ids["duplicate-event"]
        wait("claims recorded", lambda: all(job(i) for i in ids.values()), 3)
        # Real attempts would take hours, because each delay is longer than the last.
        table.update_item(
            Key={"job_id": ids["publish-exhausted"]},
            UpdateExpression="SET dispatch_attempts = :n",
            ConditionExpression="#s = :s",
            ExpressionAttributeNames={"#s": "status"},
            ExpressionAttributeValues={":n": MAX_SENDS - 1, ":s": "INGESTED"},
        )
        record = job(original)
        event = {
            "version": "0",
            "id": record["event_id"],
            "source": "aws.s3",
            "detail-type": "Object Created",
            "time": record["event_time"],
            "detail": {
                "bucket": {"name": record["source_bucket"]},
                "object": {
                    "key": record["source_key"],
                    "version-id": record["source_version_id"],
                    "size": int(record["source_size_bytes"]),
                },
            },
        }
        malformed = json.dumps({"run": run_id, "malformed": True})
        sqs.send_message(QueueUrl=out["QueueUrl"], MessageBody=json.dumps(event))
        sqs.send_message(QueueUrl=out["QueueUrl"], MessageBody=malformed)

        early = ("duplicate-event", "publish-failure", "worker-timeout")
        wait(
            "the first recoveries finish",
            lambda: all(status(ids[n]) == "COMPLETED" for n in early),
            30,
        )

        refused = ("publish-rejected", "publish-exhausted")
        wait("refused sends fail", lambda: all(status(ids[n]) == "FAILED" for n in refused), 10)
        wait("publish-failures alarm", lambda: alarm_state("publish-failures") == "ALARM", 25)

        say("experiment 8: crash a worker, pause the dispatcher, and upload a claim it will miss")
        ids["worker-crash"] = crashed = upload("fault/worker-crash")
        with contextlib.ExitStack() as cleanup:
            wait("the worker holds the lease", lambda: status(crashed) == "PROCESSING", 12)
            time.sleep(5)
            cleanup.callback(set_schedule, session, out["ScheduleName"], "ENABLED")
            set_schedule(session, out["ScheduleName"], "DISABLED")
            paused = datetime.now(UTC)
            ids["stranded"] = upload("experiment/stranded")
            wait("SQS redelivers the crashed job", lambda: status(crashed) == "COMPLETED", 20)
            wait("stale-jobs alarm", lambda: alarm_state("stale-jobs") == "ALARM", 35)
            wait(
                "dispatcher-not-running alarm",
                lambda: alarm_state("dispatcher-not-running") == "ALARM",
                25,
            )
        resumed = datetime.now(UTC)
        notes["dispatcher_paused"] = [paused.isoformat(), resumed.isoformat()]
        say("dispatcher schedule restored")
        wait("the stranded job completes", lambda: status(ids["stranded"]) == "COMPLETED", 15)

        retried = ("agent-failure", "tool-failure", "invalid-response")
        wait("retries finish", lambda: all(status(ids[n]) == "COMPLETED" for n in retried), 30)
        outage = ids["agent-outage"]
        wait("the outage job fails for good", lambda: status(outage) == "FAILED", 80)
        wait(
            "its message reaches the dead-letter queue",
            lambda: alarm_state("processing-dlq-not-empty") == "ALARM",
            25,
        )
        ids["replay"], notes["replay_key"] = replay(s3, table, outage)
        wait("the replay completes", lambda: status(ids["replay"]) == "COMPLETED", 15)
        notes["dead_letters_deleted"] = clear_dead_letter(sqs, out["ProcessingDlqUrl"], outage)
        notes["malformed_deleted"] = delete_matching(sqs, out["DlqUrl"], run_id)

        watched = (
            "ingestion-dlq-not-empty", "processing-dlq-not-empty", "stale-jobs", "jobs-failed",
            "dispatcher-not-running", "processor-errors", "agent-failures", "publish-failures",
        )  # fmt: skip
        wait("alarms return to OK", lambda: all(alarm_state(n) == "OK" for n in watched), 25)
        time.sleep(120)  # let the last notifications, logs and metrics arrive
        received = notifications()

    history = {}
    for name in (*watched, "end-to-end-latency", "processing-queue-age"):
        items = cloudwatch.describe_alarm_history(
            AlarmName=f"{prefix}-{name}",
            HistoryItemType="StateUpdate",
            StartDate=started,
            EndDate=datetime.now(UTC),
            ScanBy="TimestampAscending",
        )["AlarmHistoryItems"]
        history[name] = [
            {"at": i["Timestamp"].isoformat(), "change": i["HistorySummary"]} for i in items
        ]

    timeline = {name: entries(f'{{ $.correlation_id = "{i}" }}') for name, i in ids.items()}
    records = {name: job(i) for name, i in ids.items()}

    def events(name: str) -> list[str]:
        return [str(e["event"]) for e in timeline[name] if "event" in e]

    def measured(name: str) -> dict[str, float]:
        """Metric values published with this claim's correlation ID."""
        sums: dict[str, float] = {}
        for line in timeline[name]:
            if "_aws" in line:
                for metric in line["_aws"]["CloudWatchMetrics"][0]["Metrics"]:
                    key = metric["Name"]
                    sums[key] = sums.get(key, 0) + sum(line[key])
        return sums

    def fired(name: str) -> bool:
        return any("to ALARM" in h["change"] for h in history[name])

    def told(name: str, state: str = "ALARM") -> bool:
        wanted = f"{prefix}-{name}"
        return any(n["alarm"] == wanted and n["state"] == state for n in received)

    def completed(name: str) -> bool:
        return (
            records[name].get("status") == "COMPLETED" and measured(name).get("JobsCompleted") == 1
        )

    print()
    check(
        "1 invalid claim: recorded as REJECTED and never dispatched",
        records["invalid-claim"]["status"] == "REJECTED"
        and measured("invalid-claim").get("ClaimsRejected") == 1
        and "dispatch_claimed" not in events("invalid-claim"),
    )
    check(
        "2 duplicate event: ignored, one result",
        completed("duplicate-event") and measured("duplicate-event").get("DuplicateEvents") == 1,
    )
    check(
        "3 publication failure: released, then sent by the next run",
        completed("publish-failure")
        and measured("publish-failure").get("PublishFailures") == 1
        and int(records["publish-failure"]["dispatch_attempts"]) == 2,
    )
    check(
        "4 worker timeout: Lambda stopped it, the lease expired, the dispatcher recovered it",
        completed("worker-timeout")
        and "fault_injected" in events("worker-timeout")
        and measured("worker-timeout").get("JobsRecovered") == 1
        and fired("processor-errors"),
    )
    for number, name, code in (
        (5, "agent-failure", None),
        (6, "tool-failure", "claim_unavailable"),
        (7, "invalid-response", None),
    ):
        errors = [e.get("error_code") for e in timeline[name] if e.get("event") == "agent_failed"]
        check(
            f"{number} {name}: refused once, completed on retry",
            completed(name)
            and measured(name).get("AgentFailures") == 1
            and int(records[name]["processing_attempts"]) == 2
            and (code is None or code in errors),
        )
    check("5-7 agent failures raised the alarm", fired("agent-failures"))

    def conditions(name: str) -> set[str]:
        found = [e for e in timeline[name] if e.get("event") == "stale_job_detected"]
        return {str(e["condition"]) for e in found}

    check(
        "8 abandoned lease: reported, then taken over when SQS redelivered the message",
        completed("worker-crash")
        and bool(conditions("worker-crash"))
        and measured("worker-crash").get("JobsRecovered") == 1
        and int(records["worker-crash"]["processing_attempts"]) == 2,
    )
    check(
        "8b dispatcher outage: waiting job reported abandoned, both alarms fired, then completed",
        completed("stranded")
        and "abandoned" in conditions("stranded")
        and fired("stale-jobs")
        and fired("dispatcher-not-running"),
    )
    check(
        "9 dead letters: failed job and malformed event both reached a DLQ and raised alarms",
        records["agent-outage"].get("failure_code") == "receive_attempts_exhausted"
        and notes["dead_letters_deleted"] == 1
        and notes["malformed_deleted"] == 1
        and all(
            fired(n) for n in ("jobs-failed", "processing-dlq-not-empty", "ingestion-dlq-not-empty")
        ),
    )
    check(
        "10 replay: new linked job completed, failed job kept",
        completed("replay")
        and records["replay"].get("replay_of") == ids["agent-outage"]
        and records["agent-outage"]["status"] == "FAILED",
    )
    check(
        "11 SQS refuses a message for good: job failed at once, no retries",
        records["publish-rejected"].get("failure_code") == "publish_rejected"
        and int(records["publish-rejected"]["dispatch_attempts"]) == 1,
    )
    check(
        "12 last attempt used up: job failed with its own code",
        records["publish-exhausted"].get("failure_code") == "dispatch_attempts_exhausted"
        and int(records["publish-exhausted"]["dispatch_attempts"]) == MAX_SENDS,
    )
    sends = [e for e in timeline["publish-outage"] if e.get("event") == "publish_failed"]
    delays = [int(e["retry_in_seconds"]) for e in sends if "retry_in_seconds" in e]
    check(
        "13 sends keep failing: job kept, delays grew, alarm fired",
        records["publish-outage"]["status"] == "INGESTED"
        and len(delays) >= 3
        and delays[0] == 0
        and max(delays) > 300
        and fired("publish-failures"),
        f"delays {delays} s",
    )
    check("every alarm that fired sent a notification", all(told(n) for n in watched if fired(n)))
    check("every alarm recovered and said so", all(told(n, "OK") for n in watched if fired(n)))
    normal = records["duplicate-event"]
    linked = [e for e in timeline["duplicate-event"] if e.get("event") == "processing_started"]
    check(
        "trace context: SQS carried the dispatcher's trace to the worker",
        [e["upstream_trace_id"] for e in linked] == [normal["dispatch_trace_id"]],
    )
    check(
        "trace context: AgentCore continued the worker's trace",
        normal["processing_result"]["agent_trace_id"] == normal["processing_trace_id"],
    )

    # The dashboard must agree with the logs.
    end = datetime.now(UTC)
    totals: dict[str, float] = {}
    for line in entries("{ $._aws.Timestamp > 0 }"):
        for metric in line["_aws"]["CloudWatchMetrics"][0]["Metrics"]:
            if CATALOG[metric["Name"]].unit != "Milliseconds":
                key = f"{metric['Name']}|{line['service']}"
                totals[key] = totals.get(key, 0) + sum(line[metric["Name"]])
    differences = {}
    for key, expected in totals.items():
        name, service = key.split("|")
        actual = 0.0
        for shown in cloudwatch.get_paginator("list_metrics").paginate(
            Namespace=NAMESPACE,
            MetricName=name,
            Dimensions=[{"Name": "service", "Value": service}],
        ):
            for metric in shown["Metrics"]:
                points = cloudwatch.get_metric_statistics(
                    Namespace=NAMESPACE,
                    MetricName=name,
                    Dimensions=metric["Dimensions"],
                    StartTime=started,
                    EndTime=end,
                    Period=60 * 5,
                    Statistics=["Sum"],
                )["Datapoints"]
                actual += sum(p["Sum"] for p in points)
        if abs(actual - expected) > 1e-6:
            differences[key] = [expected, actual]
    check(
        f"CloudWatch shows exactly what the code published ({len(totals)} metrics)",
        bool(totals) and not differences,
        str(differences or ""),
    )
    print(f"\n{sum(results)}/{len(results)} checks passed")

    def slim(entry: dict[str, Any]) -> dict[str, Any]:
        drop = "location message function_arn function_memory_size environment cold_start"
        drop += " function_request_id exception stack_trace _aws"
        return {
            k: v for k, v in entry.items() if k not in drop.split() and not k.startswith("otel")
        }

    evidence = {
        "run_id": run_id,
        "started": started.isoformat(),
        "ended": end.isoformat(),
        "passed": sum(results),
        "total": len(results),
        "notes": notes,
        "ids": ids,
        "records": records,
        "metrics": {name: measured(name) for name in ids},
        "logs": {name: [slim(e) for e in timeline[name] if "event" in e] for name in ids},
        "alarms": history,
        "notifications": received,
        "published_totals": totals,
        "metric_differences": differences,
    }
    dump = json.dumps(evidence, default=str, indent=1).replace(account, "<account>")
    args.evidence.write_text(dump, encoding="utf-8")
    sys.exit(0 if all(results) else 1)


def set_schedule(session: Any, name: str, state: str) -> None:
    client = session.client("scheduler")
    current = client.get_schedule(Name=name)
    kept = ("Name", "GroupName", "Description", "ScheduleExpression", "FlexibleTimeWindow",
            "Target", "ScheduleExpressionTimezone")  # fmt: skip
    client.update_schedule(**{k: current[k] for k in kept if k in current}, State=state)


def delete_matching(sqs: Any, queue_url: str, text: str) -> int:
    deleted = 0
    for _ in range(10):
        response = sqs.receive_message(
            QueueUrl=queue_url, MaxNumberOfMessages=10, WaitTimeSeconds=2, VisibilityTimeout=15
        )
        for message in response.get("Messages", []):
            if text in message["Body"]:
                sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=message["ReceiptHandle"])
                deleted += 1
        if deleted:
            break
    return deleted


@contextlib.contextmanager
def inbox(session: Any, prefix: str, topic_arn: str, run_id: str) -> Iterator[Any]:
    """A temporary queue subscribed to the alert topic. Shows what an email subscriber would get."""
    sqs, sns = session.client("sqs"), session.client("sns")
    url = sqs.create_queue(QueueName=f"{prefix}-experiment-{run_id}")["QueueUrl"]
    try:
        arn = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["QueueArn"])["Attributes"][
            "QueueArn"
        ]
        policy = {
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": "Allow",
                    "Principal": {"Service": "sns.amazonaws.com"},
                    "Action": "sqs:SendMessage",
                    "Resource": arn,
                    "Condition": {"ArnEquals": {"aws:SourceArn": topic_arn}},
                }
            ],
        }
        sqs.set_queue_attributes(QueueUrl=url, Attributes={"Policy": json.dumps(policy)})
        subscription = sns.subscribe(
            TopicArn=topic_arn,
            Protocol="sqs",
            Endpoint=arn,
            Attributes={"RawMessageDelivery": "true"},
            ReturnSubscriptionArn=True,
        )["SubscriptionArn"]
        try:

            def read() -> list[dict[str, str]]:
                found: list[dict[str, str]] = []
                while True:
                    batch = sqs.receive_message(
                        QueueUrl=url, MaxNumberOfMessages=10, WaitTimeSeconds=5,
                        VisibilityTimeout=600,
                    ).get("Messages", [])  # fmt: skip
                    if not batch:
                        return sorted(found, key=lambda n: n["at"])
                    for message in batch:
                        body = json.loads(message["Body"])
                        found.append(
                            {
                                "alarm": body["AlarmName"],
                                "state": body["NewStateValue"],
                                "at": body["StateChangeTime"],
                                "reason": body["NewStateReason"],
                            }
                        )

            yield read
        finally:
            sns.unsubscribe(SubscriptionArn=subscription)
    finally:
        sqs.delete_queue(QueueUrl=url)


if __name__ == "__main__":
    main()
