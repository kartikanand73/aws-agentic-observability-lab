# Metrics

Namespace `AgenticObservabilityLab`. Every metric has the dimensions `environment` and `service`; some have one more.
This list matches `src/shared/metric_catalog.py`, and a test fails if they differ.

| Metric | Unit | Published by | Extra dimension | Meaning |
|---|---|---|---|---|
| `ClaimsReceived` | Count | ingestion |  | New claim files recorded, valid or not |
| `ClaimsIngested` | Count | ingestion |  | Valid claims recorded as jobs |
| `ClaimsRejected` | Count | ingestion |  | Claims recorded as invalid |
| `JobsDispatched` | Count | dispatcher |  | Job messages accepted by SQS |
| `JobsCompleted` | Count | processor |  | Results saved; at most one per job |
| `JobsFailed` | Count | processor, dispatcher |  | Jobs that ended FAILED |
| `JobsRecovered` | Count | processor, dispatcher |  | Expired leases taken over |
| `ProcessingAttempts` | Count | processor | `outcome` | Worker attempts by how they ended |
| `DuplicateEvents` | Count | ingestion |  | Upload events for a job that already exists |
| `DuplicateProcessingAttempts` | Count | processor |  | Repeated messages and late results that were ignored |
| `PublishFailures` | Count | dispatcher |  | Failed or unclear sends to SQS |
| `PublishFailuresByKind` | Count | dispatcher | `kind` | Failed sends by what they mean for a retry |
| `MissingIngestions` | Count | reconciler |  | Uploaded claim files with no job record, right now |
| `UnsupportedSummaryFigures` | Count | processor |  | Numbers in accepted summaries that match no known fact |
| `StaleJobs` | Count | reconciler |  | Unfinished jobs past their expected time, right now |
| `JobsInState` | Count | reconciler | `state` | Unfinished jobs by state, right now |
| `AgentInvocations` | Count | processor |  | Calls the worker made to the agent |
| `AgentFailures` | Count | processor |  | Calls that failed or whose answer was refused |
| `AgentInvocationLatency` | Milliseconds | processor |  | Worker's wait for the agent |
| `AgentInputTokens` | Count | claim-agent |  | Tokens sent to the model |
| `AgentOutputTokens` | Count | claim-agent |  | Tokens the model wrote |
| `EstimatedModelCost` | USD | claim-agent |  | US dollars, model only: tokens x list price |
| `ModelCalls` | Count | claim-agent |  | Model calls |
| `ToolCalls` | Count | claim-agent | `tool` | Tool calls by tool |
| `ToolFailures` | Count | claim-agent | `tool` | Tool calls that returned an error |
| `IngestionLatency` | Milliseconds | ingestion |  | Upload to job recorded |
| `SchedulingWaitTime` | Milliseconds | dispatcher |  | Job recorded to first picked up |
| `QueueWaitTime` | Milliseconds | processor |  | Sent to SQS to first received |
| `WorkerProcessingLatency` | Milliseconds | processor |  | Received to result saved |
| `EndToEndLatency` | Milliseconds | processor |  | Upload to result saved |

## Rules

**Outcomes and attempts are separate.** `ClaimsIngested`, `JobsCompleted`, `JobsFailed` and
`JobsRecovered` are published only after DynamoDB accepts the change. A job retried twice adds three to
`ProcessingAttempts` and one to `JobsCompleted`.

**IDs are never dimensions.** CloudWatch bills each combination of dimension values as its own metric, so
a correlation ID there would create new metrics for every claim. The ID is stored on the metric's log
line instead, so a spike can still be traced to claims:

```text
filter AgentFailures.0 > 0
| fields @timestamp, correlation_id
```

**Metrics are written at once, as log lines** (CloudWatch Embedded Metric Format). A crash later in the same
invocation can't lose them, no extra permission is needed, and the same code works in Lambda and in
AgentCore. *Limit:* a crash in the instant between saving a job and writing the line loses one count.

**The agent's figures come from two places on purpose.** The worker counts calls, failures and waiting
time, because it also sees timeouts. The agent counts tokens, cost, model and tool calls, because it
also knows what a failed run used.

**Strands' built-in metrics are off** (`OTEL_METRICS_EXPORTER=none`). They carry an ID for each tool call
and turn. Phase 3's 23 agent runs created 460 series, 20 per claim. Traces are not affected.

## Cost

| Figure | Source | Where |
|---|---|---|
| Estimated model cost | Tokens x list price | `EstimatedModelCost`; per job in `processing_result.agent.cost` |
| Measured runtime use | vCPU-hours and GB-hours from AgentCore, up to 60 minutes late | Dashboard; `scripts.cost_report` |
| Billed AgentCore cost | Cost Explorer, about a day late, whole account | `scripts.cost_report --billed` ($0.01 per request) |

**The first figure is model cost only, not total cost.** Prices, their source and effective date are in
`src/shared/model_prices.json`. Check them against AWS with:

```sh
uv run python -m scripts.cost_report --check-prices
```

A job's own cost covers the accepted answer. Failed attempts are in the metric and in the logs under the
same correlation ID (`estimated_model_cost_usd` on `agent_failed`).

## Monthly cost of this monitoring

At AWS list prices, 21 alarms are about $0.10 each and each custom metric is up to $0.30, charged only for
the hours it reports. The reconciler's five metrics report all the time; the rest only while claims flow.
CloudWatch's free tier covers the first 10 alarms, 10 custom metrics and 3 dashboards.
