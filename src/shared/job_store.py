"""All job state changes after ingestion go through `JobStore.transition`.

Each change is one conditional write, so DynamoDB decides every race. With an audit log, the change
and its history record are one transaction. A transition names
the states it accepts, and a job in a leased state can be taken from its owner only after the
lease expires.
"""

from collections.abc import Callable, Collection, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from boto3.dynamodb.conditions import Attr, Key
from boto3.dynamodb.types import TypeDeserializer
from botocore.exceptions import ClientError

from shared.audit import AuditLog, build_condition, sequence_is
from shared.lifecycle import JobStatus, check_transition
from shared.tracing import record_span

_deserialize = TypeDeserializer().deserialize
MAX_CONFLICTS = 5


def utc_now() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class Job:
    job_id: str
    correlation_id: str
    status: JobStatus
    source_bucket: str
    source_key: str
    source_version_id: str
    created_at: datetime
    event_time: datetime
    ingestion_trace_id: str | None
    content_sha256: str | None
    lease_token: str | None
    dispatch_attempts: int
    processing_attempts: int
    recovery_attempts: int
    lease_expires_at: int | None = None
    next_dispatch_at: int | None = None
    ingestion_context: str | None = None

    @classmethod
    def from_item(cls, item: Mapping[str, Any]) -> "Job":
        return cls(
            job_id=item["job_id"],
            correlation_id=item["correlation_id"],
            status=JobStatus(item["status"]),
            source_bucket=item["source_bucket"],
            source_key=item["source_key"],
            source_version_id=item["source_version_id"],
            created_at=datetime.fromisoformat(item["created_at"]),
            event_time=datetime.fromisoformat(item["event_time"]),
            ingestion_trace_id=item.get("trace_id"),
            content_sha256=item.get("content_sha256"),
            lease_token=item.get("lease_token"),
            dispatch_attempts=int(item.get("dispatch_attempts", 0)),
            processing_attempts=int(item.get("processing_attempts", 0)),
            recovery_attempts=int(item.get("recovery_attempts", 0)),
            lease_expires_at=int(item["lease_expires_at"]) if "lease_expires_at" in item else None,
            next_dispatch_at=int(item["next_dispatch_at"]) if "next_dispatch_at" in item else None,
            ingestion_context=item.get("trace_context"),
        )


@dataclass(frozen=True)
class TransitionResult:
    applied: bool
    # The job as it was: just before an applied change, or as found when refused.
    # None if the job does not exist.
    previous: Job | None


class JobStore:
    def __init__(
        self,
        table: Any,
        index_name: str = "",
        now: Callable[[], datetime] = utc_now,
        audit: AuditLog | None = None,
    ) -> None:
        self._table = table
        self._index_name = index_name
        self._audit = audit
        self.now = now

    def find(self, status: JobStatus, *, expired_only: bool = False) -> Iterator[Job]:
        """Query the status index, oldest first, following every page.

        The index is eventually consistent, so results are candidates only: the conditional
        claim decides.
        """
        query: dict[str, Any] = {
            "IndexName": self._index_name,
            "KeyConditionExpression": Key("status").eq(status.value),
            "Limit": 50,
        }
        if expired_only:
            query["FilterExpression"] = Attr("lease_expires_at").lte(self._epoch())
        while True:
            with record_span("query_jobs", status=status.value):
                page = self._table.query(**query)
            yield from (Job.from_item(item) for item in page["Items"])
            if "LastEvaluatedKey" not in page:
                return
            query["ExclusiveStartKey"] = page["LastEvaluatedKey"]

    def transition(
        self,
        job_id: str,
        target: JobStatus,
        *,
        token: str,
        sources: Collection[JobStatus] = (),
        expired_sources: Collection[JobStatus] = (),
        owned: bool = False,
        lease_seconds: int | None = None,
        values: Mapping[str, Any] | None = None,
        increment: Collection[str] = (),
        due_only: bool = False,
        outcome: str | None = None,
        reason: str | None = None,
    ) -> TransitionResult:
        """Move a job to `target` if it is in an accepted state.

        token: identifies the caller. It becomes the lease token and marks who made the change.
        sources: states accepted as they are.
        expired_sources: states accepted only once their lease has expired.
        owned: also require that the caller already holds the lease.
        due_only: also require that a delayed retry is due.
        outcome, reason: static codes for the audit history.
        """
        for source in (*sources, *expired_sources):
            check_transition(source, target)

        accepted: list[Any] = [Attr("status").eq(s.value) for s in sources]
        accepted += [
            Attr("status").eq(s.value) & Attr("lease_expires_at").lte(self._epoch())
            for s in expired_sources
        ]
        condition: Any = accepted[0]
        for clause in accepted[1:]:
            condition = condition | clause
        if owned:
            condition = condition & Attr("lease_token").eq(token)
        if due_only:
            due = Attr("next_dispatch_at")
            condition = condition & (due.not_exists() | due.lte(self._epoch()))

        assignments = {
            "status": target.value,
            "status_updated_at": self.now().isoformat(),
            "lease_token": token,
            **{k: v for k, v in (values or {}).items() if v is not None},
        }
        if lease_seconds is not None:
            assignments["lease_expires_at"] = self._epoch() + lease_seconds
        names = {f"#{k}": k for k in (*assignments, *increment)}
        parameters: dict[str, Any] = {f":{k}": v for k, v in assignments.items()}
        sets = [f"#{k} = :{k}" for k in assignments]
        if increment:
            parameters |= {":zero": 0, ":one": 1}
            sets += [f"#{k} = if_not_exists(#{k}, :zero) + :one" for k in increment]
        expression = "SET " + ", ".join(sets)
        if lease_seconds is None:
            names["#lease_expires_at"] = "lease_expires_at"
            expression += " REMOVE #lease_expires_at"

        if self._audit:

            def accepts(job: Job) -> bool:
                expired = job.lease_expires_at is not None and job.lease_expires_at <= self._epoch()
                return (
                    (job.status in sources or (job.status in expired_sources and expired))
                    and (not owned or job.lease_token == token)
                    and (not due_only or (job.next_dispatch_at or 0) <= self._epoch())
                )

            return self._transition_with_audit(
                self._audit,
                job_id,
                target,
                token,
                accepts,
                (condition, expression, names, parameters),
                set(increment),
                outcome or target.value.lower(),
                reason,
            )
        try:
            response = self._table.update_item(
                Key={"job_id": job_id},
                UpdateExpression=expression,
                ConditionExpression=condition,
                ExpressionAttributeNames=names,
                ExpressionAttributeValues=parameters,
                ReturnValues="ALL_OLD",
                ReturnValuesOnConditionCheckFailure="ALL_OLD",
            )
        except ClientError as error:
            if error.response["Error"]["Code"] != "ConditionalCheckFailedException":
                raise
            found = _failed_item(error)
            if found is None:
                return TransitionResult(applied=False, previous=None)
            job = Job.from_item(found)
            # The SDK may retry a write whose reply was lost. If the job already shows our
            # own change, the first attempt worked.
            ours = job.status == target and job.lease_token == token
            return TransitionResult(applied=ours, previous=job)
        return TransitionResult(applied=True, previous=Job.from_item(response["Attributes"]))

    def _transition_with_audit(
        self,
        audit: AuditLog,
        job_id: str,
        target: JobStatus,
        token: str,
        accepts: Callable[[Job], bool],
        write: tuple[Any, str, dict[str, str], dict[str, Any]],
        increment: set[str],
        outcome: str,
        reason: str | None,
    ) -> TransitionResult:
        """Read, then change the job and add its history record in one transaction.

        A transaction can't return the old item, and the history needs it, so the read comes first.
        The write succeeds only if the job has not changed since: its sequence must be the same.
        """
        condition, expression, names, parameters = write
        client = self._table.meta.client
        for attempt in range(1, MAX_CONFLICTS + 1):
            item = self._table.get_item(Key={"job_id": job_id}, ConsistentRead=True).get("Item")
            if item is None:
                return TransitionResult(applied=False, previous=None)
            job = Job.from_item(item)
            if not accepts(job):
                ours = job.status == target and job.lease_token == token
                return TransitionResult(applied=ours, previous=job)
            sequence = int(item.get("audit_sequence", 0))
            at_work = JobStatus.PROCESSING in (job.status, target)
            counter = "processing_attempts" if at_work else "dispatch_attempts"
            record = audit.put(
                job_id=job_id,
                correlation_id=job.correlation_id,
                sequence=sequence + 1,
                at=self.now(),
                previous_state=job.status.value,
                new_state=target.value,
                attempt=int(item.get(counter, 0)) + (counter in increment),
                outcome=outcome,
                reason=reason,
            )
            change = {
                "TableName": self._table.name,
                "Key": {"job_id": job_id},
                "UpdateExpression": expression.replace(
                    "SET ", "SET #audit_sequence = :audit_sequence, ", 1
                ),
                **build_condition(
                    condition & sequence_is(sequence),
                    names | {"#audit_sequence": "audit_sequence"},
                    parameters | {":audit_sequence": sequence + 1},
                ),
            }
            try:
                client.transact_write_items(TransactItems=[{"Update": change}, record])
            except ClientError as error:
                if attempt == MAX_CONFLICTS or not _lost_a_race(error):
                    raise
                continue  # someone changed the job after our read: look again
            return TransitionResult(applied=True, previous=job)
        raise AssertionError("unreachable")

    def _epoch(self) -> int:
        return int(self.now().timestamp())


def _lost_a_race(error: ClientError) -> bool:
    if error.response["Error"]["Code"] != "TransactionCanceledException":
        return False
    codes = {r.get("Code", "None") for r in error.response.get("CancellationReasons", [])}
    return codes <= {"None", "ConditionalCheckFailed", "TransactionConflict"}


def _failed_item(error: ClientError) -> dict[str, Any] | None:
    raw: Any = error.response.get("Item")
    if not raw:
        return None
    # boto3's resource layer leaves items inside errors in the wire format.
    return {name: _deserialize(value) for name, value in raw.items()}
