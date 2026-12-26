"""What a failed SQS send means, and how long to wait before the next one."""

import random
from enum import StrEnum

from botocore.exceptions import (
    BotoCoreError,
    ClientError,
    ConnectTimeoutError,
    EndpointConnectionError,
    ParamValidationError,
)


class Failure(StrEnum):
    TRANSIENT = "transient"  # not sent: throttled or no connection. Try again
    CONFIGURATION = "configuration"  # not sent: permission or queue problem. Try again, a person
    #                                  can fix it without touching the job
    PERMANENT = "permanent"  # not sent: SQS will never accept this message
    AMBIGUOUS = "ambiguous"  # it may have been sent, for example a lost reply


_THROTTLED = frozenset(
    {"Throttling", "ThrottlingException", "RequestThrottled", "TooManyRequestsException",
     "KmsThrottled", "OverLimit"}
)  # fmt: skip
_REFUSED_MESSAGE = frozenset(
    {"InvalidMessageContents", "InvalidParameterValue", "InvalidParameterValueException",
     "MissingParameter", "MessageTooLong", "UnsupportedOperation"}
)  # fmt: skip


def classify(error: ClientError | BotoCoreError) -> tuple[Failure, str]:
    """The kind of failure and a static code that is safe to log."""
    if not isinstance(error, ClientError):
        name = type(error).__name__
        if isinstance(error, ParamValidationError):
            return Failure.PERMANENT, name
        if isinstance(error, (ConnectTimeoutError, EndpointConnectionError)):
            return Failure.TRANSIENT, name
        return Failure.AMBIGUOUS, name
    code = str(error.response["Error"]["Code"])
    status = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 500)
    if code in _THROTTLED or status == 429:
        return Failure.TRANSIENT, code
    if not 400 <= status < 500:
        return Failure.AMBIGUOUS, code
    return (Failure.PERMANENT if code in _REFUSED_MESSAGE else Failure.CONFIGURATION), code


def backoff_seconds(attempt: int, base: int, cap: int) -> int:
    """Exponential, with half the delay random so jobs that failed together don't return together.

    The first retry has no extra delay: the five-minute schedule already provides one.
    """
    if attempt <= 1:
        return 0
    ceiling = min(cap, base * 2 ** (attempt - 2))
    return ceiling // 2 + random.randint(0, ceiling // 2)  # noqa: S311 - not a security use
