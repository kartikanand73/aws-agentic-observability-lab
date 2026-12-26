"""Duration, cold start and memory of each Lambda function, from its own platform logs.

uv run python -m scripts.latency_report --since 2026-12-26T16:10 --until 2026-12-26T18:00
uv run python -m scripts.latency_report --since 2026-12-26T19:00

Times are UTC. Run it for a period before and after a change to compare them.
"""

import json
import statistics
from datetime import UTC, datetime
from typing import Any

from scripts._common import connect, parser


def percentile(values: list[float], share: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(len(ordered) * share))]


def summarize(reports: list[dict[str, Any]]) -> dict[str, float | int | None]:
    """Warm and cold runs are separate: a cold run also loads code and connects."""
    cold = [r for r in reports if "initDurationMs" in r]
    warm = [r["durationMs"] for r in reports if "initDurationMs" not in r]
    return {
        "warm_runs": len(warm),
        "warm_p50_ms": round(statistics.median(warm)) if warm else None,
        "warm_p95_ms": round(percentile(warm, 0.95)) if warm else None,
        "cold_runs": len(cold),
        "cold_init_ms": round(statistics.median(r["initDurationMs"] for r in cold))
        if cold
        else None,
        "cold_run_ms": round(statistics.median(r["durationMs"] for r in cold)) if cold else None,
        "max_memory_mb": max((r["maxMemoryUsedMB"] for r in reports), default=None),
    }


def utc_ms(text: str) -> int:
    return int(datetime.fromisoformat(text).replace(tzinfo=UTC).timestamp() * 1000)


def main() -> None:
    cli = parser("Lambda latency report")
    cli.add_argument("--since", required=True)
    cli.add_argument("--until")
    args = cli.parse_args()
    session, _ = connect(args)
    logs = session.client("logs")
    end: Any = {"endTime": utc_ms(args.until)} if args.until else {}
    for name in ("ingestion", "dispatcher", "processor", "reconciler"):
        pages = logs.get_paginator("filter_log_events").paginate(
            logGroupName=f"/aws/lambda/ai-obs-{args.env}-{name}",
            startTime=utc_ms(args.since),
            filterPattern='{ $.type = "platform.report" }',
            **end,
        )
        reports = [
            json.loads(e["message"])["record"]["metrics"] for page in pages for e in page["events"]
        ]
        print(f"{name:<11} {json.dumps(summarize(reports))}")


if __name__ == "__main__":
    main()
