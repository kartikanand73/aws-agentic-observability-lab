"""Save what the environment recorded, before it is destroyed.

uv run python -m scripts.export_evidence --since 2026-12-25T00:00

Writes to evidence/<environment>/, which Git ignores. Account IDs and access key IDs are replaced.
Choose what to copy into docs/ by hand.
"""

import gzip
import json
import re
from collections.abc import Iterable
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import boto3

from scripts._common import ROOT, connect, outputs, parser
from scripts.latency_report import utc_ms

_KEY_ID = re.compile(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b")


def clean(text: str, account: str) -> str:
    return _KEY_ID.sub("<access key id>", text.replace(account, "<account>"))


def plain(value: Any) -> Any:
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    return str(value)


class Exporter:
    def __init__(self, session: boto3.Session, account: str, folder: Path) -> None:
        self._session, self._account, self._folder = session, account, folder
        folder.mkdir(parents=True, exist_ok=True)

    def json(self, name: str, value: Any) -> None:
        text = json.dumps(value, indent=1, default=plain)
        (self._folder / name).write_text(clean(text, self._account), encoding="utf-8")
        print(f"  {name}")

    def log_lines(self, name: str, messages: Iterable[str]) -> None:
        count = 0
        with gzip.open(self._folder / name, "wt", encoding="utf-8") as file:
            for message in messages:
                file.write(clean(message.rstrip("\n"), self._account) + "\n")
                count += 1
        print(f"  {name}: {count} lines")

    def logs(self, group: str, since: int, pattern: str = "") -> Iterable[str]:
        pages = self._session.client("logs").get_paginator("filter_log_events")
        for page in pages.paginate(logGroupName=group, startTime=since, filterPattern=pattern):
            yield from (str(e["message"]) for e in page["events"])

    def table(self, name: str) -> list[dict[str, Any]]:
        table = self._session.resource("dynamodb").Table(name)
        items: list[dict[str, Any]] = []
        page: Any = table.scan()
        while True:
            items += page["Items"]
            if "LastEvaluatedKey" not in page:
                return items
            page = table.scan(ExclusiveStartKey=page["LastEvaluatedKey"])

    def alarms(self, prefix: str, since: datetime) -> None:
        client = self._session.client("cloudwatch")
        found = [
            a
            for p in client.get_paginator("describe_alarms").paginate(AlarmNamePrefix=f"{prefix}-")
            for a in p["MetricAlarms"]
        ]
        self.json("alarms.json", {str(a["AlarmName"]): a["StateValue"] for a in found})
        history = [
            {"alarm": h["AlarmName"], "at": h["Timestamp"], "change": h["HistorySummary"]}
            for a in found
            for p in client.get_paginator("describe_alarm_history").paginate(
                AlarmName=a["AlarmName"], HistoryItemType="StateUpdate", StartDate=since
            )
            for h in p["AlarmHistoryItems"]
        ]
        self.json("alarm-history.json", sorted(history, key=lambda h: str(h["at"])))

    def dashboard(self, name: str, since: datetime) -> None:
        """The dashboard's definition, and a picture of each graph drawn by CloudWatch."""
        client = self._session.client("cloudwatch")
        body = json.loads(client.get_dashboard(DashboardName=name)["DashboardBody"])
        self.json("dashboard.json", body)
        pictures = self._folder / "dashboard"
        pictures.mkdir(exist_ok=True)
        number = 0
        for widget in body["widgets"]:
            if widget["type"] != "metric" or "metrics" not in widget["properties"]:
                continue
            number += 1
            drawing = {
                **widget["properties"],
                "start": since.isoformat(), "end": datetime.now(UTC).isoformat(),
                "width": 900, "height": 400,
            }  # fmt: skip
            image = client.get_metric_widget_image(MetricWidget=json.dumps(drawing))
            title = re.sub(r"[^a-z0-9]+", "-", str(drawing.get("title", "graph")).lower()).strip(
                "-"
            )
            (pictures / f"{number:02}-{title}.png").write_bytes(image["MetricWidgetImage"])
        print(f"  dashboard/: {number} pictures")


def main() -> None:
    cli = parser("Export evidence")
    cli.add_argument("--since", required=True, help="UTC, for example 2026-12-25T00:00")
    args = cli.parse_args()
    session, account = connect(args)
    out = outputs(session, args.env)
    prefix = f"ai-obs-{args.env}"
    since_ms, since = utc_ms(args.since), datetime.fromisoformat(args.since).replace(tzinfo=UTC)
    folder = ROOT / "evidence" / args.env
    exporter = Exporter(session, account, folder)
    print(f"Writing to {folder}")
    exporter.json("outputs.json", out)
    exporter.json("jobs.json", exporter.table(out["TableName"]))
    exporter.json("job-history.json", exporter.table(out["AuditTableName"]))
    exporter.alarms(prefix, since)
    exporter.dashboard(out["DashboardName"], since)
    for name in ("ingestion", "dispatcher", "processor", "reconciler"):
        exporter.log_lines(
            f"logs-{name}.jsonl.gz", exporter.logs(f"/aws/lambda/{prefix}-{name}", since_ms)
        )
    if out.get("AgentLogGroupName"):
        exporter.log_lines("logs-agent.jsonl.gz", exporter.logs(out["AgentLogGroupName"], since_ms))
    # The spans of functions and agent both contain the environment's name in one of these forms.
    pattern = f'?"{prefix}-" ?"{prefix.replace("-", "_")}_"'
    exporter.log_lines("spans.jsonl.gz", exporter.logs("aws/spans", since_ms, pattern))


if __name__ == "__main__":
    main()
