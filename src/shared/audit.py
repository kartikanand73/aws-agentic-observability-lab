"""The append-only history of every job state change.

Each record is written in the same DynamoDB transaction as the change it describes, so the two can't
disagree. `sequence` counts a job's changes and is also stored on the job: a missing or extra record
is visible as a gap.

Records hold IDs, states and static codes only: no claim content, prompts or model text.
"""

import os
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from boto3.dynamodb.conditions import Attr, ConditionExpressionBuilder

from shared.trace_context import current_trace_id

RETENTION_DAYS = 30


@dataclass(frozen=True)
class AuditLog:
    table_name: str
    retention_days: int = RETENTION_DAYS

    def put(
        self,
        *,
        job_id: str,
        correlation_id: str,
        sequence: int,
        at: datetime,
        previous_state: str | None,
        new_state: str,
        attempt: int,
        outcome: str,
        reason: str | None,
    ) -> dict[str, Any]:
        """One transaction item that adds a record and refuses to overwrite one."""
        item = {
            "job_id": job_id,
            "sequence": sequence,
            "event_id": f"{job_id}#{sequence}",
            "correlation_id": correlation_id,
            "occurred_at": at.isoformat(),
            "previous_state": previous_state,
            "new_state": new_state,
            "component": os.getenv("POWERTOOLS_SERVICE_NAME", "local"),
            "attempt": attempt,
            "trace_id": current_trace_id(),
            "outcome": outcome,
            "reason": reason,
            "expires_at": int(at.timestamp()) + self.retention_days * 86_400,
        }
        return {
            "Put": {
                "TableName": self.table_name,
                "Item": {k: v for k, v in item.items() if v is not None},
                "ConditionExpression": "attribute_not_exists(job_id)",
            }
        }


def audit_log_from_env() -> AuditLog | None:
    name = os.getenv("AUDIT_TABLE_NAME")
    if not name:
        return None
    return AuditLog(name, int(os.getenv("AUDIT_RETENTION_DAYS", str(RETENTION_DAYS))))


def build_condition(
    condition: Any, names: Mapping[str, str], values: Mapping[str, Any]
) -> dict[str, Any]:
    """boto3 expands `Attr` conditions only at the top level of a request, not in transactions."""
    built = ConditionExpressionBuilder().build_expression(condition, is_key_condition=False)
    return {
        "ConditionExpression": built.condition_expression,
        "ExpressionAttributeNames": {**names, **built.attribute_name_placeholders},
        "ExpressionAttributeValues": {**values, **built.attribute_value_placeholders},
    }


def sequence_is(value: int) -> Any:
    """Jobs created before the audit history have no sequence yet."""
    field = Attr("audit_sequence")
    return field.eq(value) if value else field.not_exists()
