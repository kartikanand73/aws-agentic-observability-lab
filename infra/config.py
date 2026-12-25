"""Environment configuration: every resource name derives from `prefix`."""

import re
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

REGION = "us-east-1"
POWERTOOLS_LAYER_ARN = (
    f"arn:aws:lambda:{REGION}:017000801446:layer:AWSLambdaPowertoolsPythonV3-python312-arm64:46"
)
# CloudWatch Logs accepts only specific retention values.
ALLOWED_RETENTION_DAYS = frozenset({1, 3, 5, 7, 14, 30, 60, 90, 120, 150, 180, 365})


@dataclass(frozen=True)
class EnvConfig:
    env_name: str
    log_retention_days: int
    region: str = REGION
    incoming_prefix: str = "claims/incoming/"
    max_object_bytes: int = 1_048_576
    function_timeout_seconds: int = 15
    max_receive_count: int = 5
    batch_size: int = 10
    max_concurrency: int = 5

    @property
    def prefix(self) -> str:
        return f"ai-obs-{self.env_name}"

    @property
    def visibility_timeout_seconds(self) -> int:
        """AWS recommends at least six times the function timeout."""
        return self.function_timeout_seconds * 6


def load_config(get_context: Callable[[str], Any]) -> EnvConfig:
    env_name = str(get_context("env") or "dev")
    if not re.fullmatch(r"[a-z][a-z0-9]{1,9}", env_name):
        raise ValueError(f"env must be 2-10 lowercase letters or digits, got {env_name!r}")
    retention = int(get_context("log_retention_days") or 14)
    if retention not in ALLOWED_RETENTION_DAYS:
        raise ValueError(
            f"log_retention_days must be one of {sorted(ALLOWED_RETENTION_DAYS)}, got {retention}"
        )
    return EnvConfig(env_name=env_name, log_retention_days=retention)
