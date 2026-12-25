"""The only module that touches the X-Ray SDK.

Powertools Tracer wraps the AWS X-Ray SDK, whose support ends on 2027-02-25. Keeping it here
means a move to OpenTelemetry changes this file and no business code.
"""

import os
from collections.abc import Generator
from contextlib import contextmanager

from aws_lambda_powertools import Tracer

tracer = Tracer()


@contextmanager
def record_span(name: str, **annotations: str) -> Generator[None, None, None]:
    """One subsegment per SQS record; annotations are searchable in X-Ray."""
    with tracer.provider.in_subsegment(name=name) as subsegment:
        for key, value in annotations.items():
            subsegment.put_annotation(key, value)
        yield


def current_trace_id() -> str | None:
    header = os.getenv("_X_AMZN_TRACE_ID", "")
    parts = dict(p.split("=", 1) for p in header.split(";") if "=" in p)
    return parts.get("Root")
