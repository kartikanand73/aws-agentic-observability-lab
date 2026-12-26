"""Every metric this application publishes. The dashboard, alarms, tests and docs all use this list.

Each metric has one meaning and one place that publishes it per service, so sums never double count.
"""

from dataclasses import dataclass

NAMESPACE = "AgenticObservabilityLab"
COUNT = "Count"
MS = "Milliseconds"
NONE = "None"  # CloudWatch has no currency unit


@dataclass(frozen=True)
class Metric:
    unit: str
    services: tuple[str, ...]  # who publishes it
    meaning: str
    extra: str | None = None  # a third dimension, on top of environment and service


ING, DIS, PRO, REC, AGT = ("ingestion", "dispatcher", "processor", "reconciler", "claim-agent")

CATALOG: dict[str, Metric] = {
    # Committed outcomes: published only after DynamoDB accepted the change.
    "ClaimsReceived": Metric(COUNT, (ING,), "New claim files recorded, valid or not"),
    "ClaimsIngested": Metric(COUNT, (ING,), "Valid claims recorded as jobs"),
    "ClaimsRejected": Metric(COUNT, (ING,), "Claims recorded as invalid"),
    "JobsDispatched": Metric(COUNT, (DIS,), "Job messages accepted by SQS"),
    "JobsCompleted": Metric(COUNT, (PRO,), "Results saved; at most one per job"),
    "JobsFailed": Metric(COUNT, (PRO, DIS), "Jobs that ended FAILED"),
    "JobsRecovered": Metric(COUNT, (PRO, DIS), "Expired leases taken over"),
    # Attempts and duplicates: work that may not have changed anything.
    "ProcessingAttempts": Metric(
        COUNT, (PRO,), "Worker attempts by how they ended", extra="outcome"
    ),
    "DuplicateEvents": Metric(COUNT, (ING,), "Upload events for a job that already exists"),
    "DuplicateProcessingAttempts": Metric(
        COUNT, (PRO,), "Repeated messages and late results that were ignored"
    ),
    "PublishFailures": Metric(COUNT, (DIS,), "Failed or unclear sends to SQS"),
    "PublishFailuresByKind": Metric(
        COUNT, (DIS,), "Failed sends by what they mean for a retry", extra="kind"
    ),
    # Reconciler snapshots, every five minutes.
    "StaleJobs": Metric(COUNT, (REC,), "Unfinished jobs past their expected time, right now"),
    "MissingIngestions": Metric(
        COUNT, (REC,), "Uploaded claim files with no job record, right now"
    ),
    "JobsInState": Metric(COUNT, (REC,), "Unfinished jobs by state, right now", extra="state"),
    # Agent, seen from the worker.
    "AgentInvocations": Metric(COUNT, (PRO,), "Calls the worker made to the agent"),
    "AgentFailures": Metric(COUNT, (PRO,), "Calls that failed or whose answer was refused"),
    "UnsupportedSummaryFigures": Metric(
        COUNT, (PRO,), "Numbers in accepted summaries that match no known fact"
    ),
    "AgentInvocationLatency": Metric(MS, (PRO,), "Worker's wait for the agent"),
    # Agent, seen from inside. Includes runs that failed after using the model.
    "AgentInputTokens": Metric(COUNT, (AGT,), "Tokens sent to the model"),
    "AgentOutputTokens": Metric(COUNT, (AGT,), "Tokens the model wrote"),
    "EstimatedModelCost": Metric(NONE, (AGT,), "US dollars, model only: tokens x list price"),
    "ModelCalls": Metric(COUNT, (AGT,), "Model calls"),
    "ToolCalls": Metric(COUNT, (AGT,), "Tool calls by tool", extra="tool"),
    "ToolFailures": Metric(COUNT, (AGT,), "Tool calls that returned an error", extra="tool"),
    # Latency
    "IngestionLatency": Metric(MS, (ING,), "Upload to job recorded"),
    "SchedulingWaitTime": Metric(MS, (DIS,), "Job recorded to first picked up"),
    "QueueWaitTime": Metric(MS, (PRO,), "Sent to SQS to first received"),
    "WorkerProcessingLatency": Metric(MS, (PRO,), "Received to result saved"),
    "EndToEndLatency": Metric(MS, (PRO,), "Upload to result saved"),
}
