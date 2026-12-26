"""Trace IDs and W3C trace contexts as plain text. No tracing library is needed.

AWS header:  Root=1-<8 hex>-<24 hex>;Parent=<16 hex>;Sampled=1
W3C context: 00-<32 hex>-<16 hex>-01
"""

import os
import re

_CONTEXT = re.compile(r"^00-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$")


def _fields(header: str | None) -> dict[str, str]:
    return dict(p.split("=", 1) for p in (header or "").split(";") if "=" in p)


def trace_id_from_header(header: str | None) -> str | None:
    """Extract the trace ID from an X-Ray header such as `Root=1-...;Parent=...;Sampled=1`."""
    return _fields(header).get("Root")


def context_from_header(header: str | None) -> str | None:
    """The same position in the same trace, in W3C form. None if the header is incomplete."""
    fields = _fields(header)
    trace_id = fields.get("Root", "").removeprefix("1-").replace("-", "")
    sampled = "01" if fields.get("Sampled") == "1" else "00"
    context = f"00-{trace_id}-{fields.get('Parent', '')}-{sampled}"
    return context if _CONTEXT.match(context) else None


def parse_context(context: str | None) -> tuple[int, int, int] | None:
    """Trace ID, span ID and flags, or None if this is not a usable context."""
    match = _CONTEXT.match(context or "")
    if not match:
        return None
    trace_id, span_id, flags = (int(part, 16) for part in match.groups())
    return (trace_id, span_id, flags) if trace_id and span_id else None


def current_trace_id() -> str | None:
    """Lambda sets this for every invocation. Both tracing libraries continue the same trace."""
    return trace_id_from_header(os.getenv("_X_AMZN_TRACE_ID"))
