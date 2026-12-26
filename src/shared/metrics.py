"""Publishes metrics as CloudWatch Embedded Metric Format log lines.

The same code runs in Lambda and in AgentCore Runtime, because both send stdout to CloudWatch Logs.

Each call writes its line at once instead of at the end of the invocation, so a later timeout or
crash can't lose a metric for work that is already committed.
"""

import logging
import os

from aws_lambda_powertools.metrics import EphemeralMetrics

from shared.metric_catalog import CATALOG, NAMESPACE

_log = logging.getLogger(__name__)


def record(
    values: dict[str, float],
    *,
    correlation_id: str | None = None,
    **extra: str,
) -> None:
    """Publish one or more catalog metrics.

    `correlation_id` is stored on the log line, never as a dimension: a dimension would create a
    new, separately billed metric for every claim.
    """
    for name in values:
        needed = {CATALOG[name].extra} - {None}
        if needed != set(extra):
            raise ValueError(f"{name} takes the extra dimensions {sorted(map(str, needed))}")
    if not values:
        return
    try:
        metrics = EphemeralMetrics(namespace=NAMESPACE)
        metrics.add_dimension("environment", os.getenv("ENVIRONMENT", "local"))
        for key, value in extra.items():
            metrics.add_dimension(key, value)
        for name, number in values.items():
            metrics.add_metric(name=name, unit=CATALOG[name].unit, value=float(number))
        if correlation_id:
            metrics.add_metadata("correlation_id", correlation_id)
        metrics.flush_metrics()
    except Exception:
        # Losing a number is acceptable. Failing a claim because of one is not.
        _log.warning("metric_not_recorded")
