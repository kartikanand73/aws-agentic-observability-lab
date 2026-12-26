"""Job persistence. One conditional write is the whole idempotency mechanism."""

from datetime import datetime
from typing import Any

from botocore.exceptions import ClientError

from shared.audit import AuditLog


class JobRepository:
    def __init__(self, table: Any, audit: AuditLog | None = None) -> None:
        self._table = table
        self._audit = audit

    def create_if_absent(self, item: dict[str, Any]) -> bool:
        """Return True if the job was created, False if it already existed."""
        condition = "attribute_not_exists(job_id)"
        try:
            if self._audit is None:
                self._table.put_item(Item=item, ConditionExpression=condition)
            else:
                self._create_with_audit(self._audit, item, condition)
        except ClientError as error:
            if _already_exists(error):
                return False
            raise
        return True

    def _create_with_audit(self, audit: AuditLog, item: dict[str, Any], condition: str) -> None:
        errors = item.get("validation_errors")
        record = audit.put(
            job_id=item["job_id"],
            correlation_id=item["correlation_id"],
            sequence=1,
            at=datetime.fromisoformat(item["created_at"]),
            previous_state=None,
            new_state=item["status"],
            attempt=1,
            outcome="rejected" if errors else "replayed" if "replay_of" in item else "ingested",
            reason=errors[0]["code"] if errors else item.get("replay_of"),
        )
        job = {
            "TableName": self._table.name,
            "Item": item | {"audit_sequence": 1},
            "ConditionExpression": condition,
        }
        self._table.meta.client.transact_write_items(TransactItems=[{"Put": job}, record])


def _already_exists(error: ClientError) -> bool:
    code = error.response["Error"]["Code"]
    if code == "TransactionCanceledException":
        reasons = error.response.get("CancellationReasons", [])
        return bool(reasons) and reasons[0].get("Code") == "ConditionalCheckFailed"
    return code == "ConditionalCheckFailedException"
