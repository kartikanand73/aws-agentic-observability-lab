"""The only module that touches the X-Ray SDK.

Powertools Tracer wraps the AWS X-Ray SDK, whose support ends on 2027-02-25. Keeping it here
means a move to OpenTelemetry changes this file and no business code.

Tracer also patches boto3. That records each AWS call as a subsegment and adds the current
trace header to requests, which is how SQS receives it.
"""

import os
from collections.abc import Generator
from contextlib import contextmanager

from aws_lambda_powertools import Tracer

tracer = Tracer()


@contextmanager
def record_span(name: str, **annotations: str | None) -> Generator[None, None, None]:
    """Time a unit of work. Annotations are searchable; None values are left out."""
    with tracer.provider.in_subsegment(name=name) as subsegment:
        for key, value in annotations.items():
            if value is not None:
                subsegment.put_annotation(key, value)
        yield


def trace_id_from_header(header: str | None) -> str | None:
    """Extract the trace ID from an X-Ray header such as `Root=1-...;Parent=...;Sampled=1`."""
    parts = dict(p.split("=", 1) for p in (header or "").split(";") if "=" in p)
    return parts.get("Root")


def current_trace_id() -> str | None:
    return trace_id_from_header(os.getenv("_X_AMZN_TRACE_ID"))
