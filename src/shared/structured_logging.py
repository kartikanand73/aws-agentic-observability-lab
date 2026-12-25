"""Shared JSON logger. Every function in this lab logs through `get_logger`.

Rule: never pass claim content or rejected values to the logger, only identifiers and
error codes.
"""

import os
from collections.abc import Generator
from contextlib import contextmanager
from typing import Any

from aws_lambda_powertools import Logger


def get_logger() -> Logger:
    """Service name and level come from the Lambda environment."""
    return Logger(environment=os.getenv("ENVIRONMENT", "local"), utc=True)


@contextmanager
def log_context(logger: Logger, **keys: Any) -> Generator[None, None, None]:
    """Add keys to every log line in the block, then remove them so records can't mix."""
    with logger.append_context_keys(**keys):
        yield
