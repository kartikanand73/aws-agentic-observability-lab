"""The X-Ray SDK, through Powertools Tracer. Importing this module patches boto3."""

import os
from collections.abc import Callable, Generator
from contextlib import contextmanager
from typing import Any

from aws_lambda_powertools import Tracer

from shared.trace_context import context_from_header


class XRayBackend:
    def __init__(self) -> None:
        self._tracer = Tracer()

    @contextmanager
    def span(self, name: str, annotations: dict[str, str]) -> Generator[None, None, None]:
        with self._tracer.provider.in_subsegment(name=name) as subsegment:
            for key, value in annotations.items():
                subsegment.put_annotation(key, value)
            yield

    def link(self, context: str | None, relation: str) -> None:
        """The SDK has no API for links."""

    def context(self) -> str | None:
        return context_from_header(os.getenv("_X_AMZN_TRACE_ID"))

    def handler(self, function: Callable[..., Any]) -> Callable[..., Any]:
        return self._tracer.capture_lambda_handler(
            function, capture_response=False, capture_error=False
        )
