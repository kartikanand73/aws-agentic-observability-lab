"""Shared JSON logger. Every function in this lab logs through `get_logger`.

Rule: never pass claim content or rejected values to the logger, only identifiers, states,
timings and error codes.
"""

import os
from collections.abc import Generator
from contextlib import contextmanager
from datetime import datetime
from time import perf_counter
from typing import Any, Protocol

from aws_lambda_powertools import Logger


class Emit(Protocol):
    def __call__(self, event: str, *, level: str = "info", **fields: Any) -> None: ...


def get_logger() -> Logger:
    """Service name and level come from the Lambda environment."""
    return Logger(environment=os.getenv("ENVIRONMENT", "local"), utc=True)


@contextmanager
def log_context(logger: Logger, **keys: Any) -> Generator[Emit, None, None]:
    """Add keys to every log line in the block, then remove them so records can't mix.

    Yields `emit`, which logs a named event with the milliseconds since the block began.
    Blocks must not be nested: leaving the inner one would remove shared keys from the outer.
    """
    started = perf_counter()

    def emit(event: str, *, level: str = "info", **fields: Any) -> None:
        duration = round((perf_counter() - started) * 1000, 1)
        # stacklevel makes `location` point at the caller instead of this helper.
        getattr(logger, level)(event, event=event, duration_ms=duration, stacklevel=3, **fields)

    with logger.append_context_keys(**keys):
        yield emit


def elapsed_ms(start: datetime, end: datetime) -> int:
    return round((end - start).total_seconds() * 1000)
