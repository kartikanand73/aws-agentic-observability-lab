"""Print the spans of a trace as a tree, with links to other traces.

uv run python -m scripts.trace_tree --claim <correlation id>     # every trace of a claim
uv run python -m scripts.trace_tree --function reconciler        # its latest trace
uv run python -m scripts.trace_tree --trace <trace id>

Reads the aws/spans log group, so CloudWatch Transaction Search must be on.
"""

import json
import time
from typing import Any

from scripts._common import connect, parser

Span = dict[str, Any]


def library(span: Span) -> str:
    sdk = span.get("resource", {}).get("attributes", {}).get("telemetry.sdk.name")
    return "otel" if sdk == "opentelemetry" else "aws/x-ray"


def tree(spans: list[Span]) -> list[str]:
    """One line per span, children under their parents. Unknown parents start a new branch."""
    # AWS also stores unfinished copies of a span. Keep the finished one.
    finished_last = sorted(spans, key=lambda s: bool(s.get("durationNano")))
    unique = {s["spanId"]: s for s in finished_last}
    children: dict[str | None, list[Span]] = {}
    for span in unique.values():
        parent = span.get("parentSpanId")
        children.setdefault(parent if parent in unique else None, []).append(span)
    lines: list[str] = []

    def walk(parent: str | None, depth: int) -> None:
        for span in sorted(children.get(parent, []), key=lambda s: s.get("startTimeUnixNano") or 0):
            took = f"{(span.get('durationNano') or 0) / 1e6:.0f} ms"
            links = [
                f"{link.get('attributes', {}).get('relation', 'linked')}:{link['traceId'][:8]}"
                for link in span.get("links") or []
            ]
            failed = " ERROR" if span.get("status", {}).get("code") == "ERROR" else ""
            suffix = f"  -> {', '.join(links)}" if links else ""
            lines.append(f"{'  ' * depth}{span['name']}  [{library(span)}] {took}{failed}{suffix}")
            walk(span["spanId"], depth + 1)

    walk(None, 0)
    return lines


def main() -> None:
    cli = parser("Show traces as trees")
    choice = cli.add_mutually_exclusive_group(required=True)
    choice.add_argument("--claim")
    choice.add_argument("--function")
    choice.add_argument("--trace")
    cli.add_argument("--hours", type=float, default=2)
    args = cli.parse_args()
    session, _ = connect(args)
    logs = session.client("logs")

    def search(pattern: str) -> list[Span]:
        pages = logs.get_paginator("filter_log_events").paginate(
            logGroupName="aws/spans",
            startTime=int((time.time() - args.hours * 3600) * 1000),
            filterPattern=pattern,
        )
        return [json.loads(e["message"]) for page in pages for e in page["events"]]

    if args.trace:
        ids = [args.trace.removeprefix("1-").replace("-", "")]
    elif args.claim:
        found = search(f'{{ $.attributes.correlation_id = "{args.claim}" }}')
        found.sort(key=lambda s: s.get("startTimeUnixNano") or 0)
        ids = list(dict.fromkeys(s["traceId"] for s in found))
    else:
        name = f"ai-obs-{args.env}-{args.function}"
        found = [
            s
            for s in search(f'"{name}"')
            if s.get("resource", {}).get("attributes", {}).get("service.name") == name
        ]
        found.sort(key=lambda s: s.get("startTimeUnixNano") or 0)
        ids = [found[-1]["traceId"]] if found else []
    if not ids:
        raise SystemExit("No spans found. They can take a minute or two to arrive")
    for trace_id in ids:
        print(f"\nTrace {trace_id}")
        print("\n".join(tree(search(f'{{ $.traceId = "{trace_id}" }}'))))


if __name__ == "__main__":
    main()
