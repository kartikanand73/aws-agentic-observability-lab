"""Job persistence. One conditional write is the whole idempotency mechanism."""

from typing import Any

from botocore.exceptions import ClientError


class JobRepository:
    def __init__(self, table: Any) -> None:
        self._table = table

    def create_if_absent(self, item: dict[str, Any]) -> bool:
        """Return True if the job was created, False if it already existed."""
        try:
            self._table.put_item(
                Item=item,
                ConditionExpression="attribute_not_exists(job_id)",
            )
        except ClientError as error:
            if error.response["Error"]["Code"] == "ConditionalCheckFailedException":
                return False
            raise
        return True
