"""Job states and the only transitions the system may make."""

from enum import StrEnum


class JobStatus(StrEnum):
    INGESTED = "INGESTED"
    REJECTED = "REJECTED"
    DISPATCHING = "DISPATCHING"
    QUEUED = "QUEUED"
    PROCESSING = "PROCESSING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"


S = JobStatus

ALLOWED_TRANSITIONS: dict[JobStatus, frozenset[JobStatus]] = {
    S.INGESTED: frozenset({S.DISPATCHING}),
    S.DISPATCHING: frozenset(
        {
            S.QUEUED,  # publish confirmed
            S.INGESTED,  # publish definitely failed
            S.PROCESSING,  # the worker got the message before the confirmation was saved
            S.DISPATCHING,  # abandoned claim taken over after its lease expired
            S.FAILED,  # SQS refused the message for good, or too many times
        }
    ),
    S.QUEUED: frozenset(
        {
            S.PROCESSING,
            S.DISPATCHING,  # message lost: sent again after the lease expired
            S.FAILED,  # recovered too many times
        }
    ),
    S.PROCESSING: frozenset(
        {
            S.COMPLETED,
            S.FAILED,
            S.QUEUED,  # retryable error: SQS will redeliver
            S.PROCESSING,  # abandoned lease taken over by another worker
            S.DISPATCHING,  # abandoned lease recovered by the dispatcher
        }
    ),
    S.REJECTED: frozenset(),
    S.COMPLETED: frozenset(),
    S.FAILED: frozenset(),
}

# States that carry a lease and so can be abandoned.
LEASED = (S.DISPATCHING, S.QUEUED, S.PROCESSING)


class IllegalTransitionError(Exception):
    """A programming error: code asked for a transition the lifecycle forbids."""


def check_transition(source: JobStatus, target: JobStatus) -> None:
    if target not in ALLOWED_TRANSITIONS[source]:
        raise IllegalTransitionError(f"{source} -> {target}")
