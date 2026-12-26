# Architecture

```mermaid
flowchart TB
  subgraph P1[Phase 1: ingestion]
    direction LR
    U[Uploader] -->|PutObject| S3[(S3 claims bucket<br/>versioned, private)]
    S3 -->|Object Created| EB[EventBridge rule]
    EB --> Q[SQS ingestion queue]
    EB -.->|delivery failure| TD[Events DLQ]
    Q --> L[Ingestion Lambda]
    Q -.->|5 failed receives| D[Ingestion DLQ]
  end
  subgraph P2[Phase 2: scheduled processing]
    direction LR
    SCH[EventBridge Scheduler<br/>every 5 minutes] --> DISP[Dispatcher Lambda]
    DISP -->|SendMessage| PQ[SQS processing queue]
    PQ --> W[Processing worker Lambda]
    PQ -.->|5 failed receives| PD[Processing DLQ]
  end
  subgraph P3[Phase 3: agent in AgentCore Runtime]
    direction LR
    A[Claims analysis agent<br/>Strands] --> M[Bedrock model<br/>Nova 2 Lite]
    A --> T[read_claim<br/>analyze_claim<br/>check_policy_rules]
  end
  subgraph P4[Phase 4: operations]
    direction LR
    SCH2[EventBridge Scheduler<br/>every 5 minutes] --> R[Reconciler Lambda<br/>read-only]
    CW[CloudWatch metrics] --> DASH[Dashboard]
    CW --> AL[21 alarms] --> SNS[SNS topic] --> OP[Operator]
  end
  W <-->|InvokeAgentRuntime| A
  DB[(DynamoDB jobs<br/>+ status index)]
  L -->|conditional PutItem| DB
  DB -->|Query status index| DISP
  DISP -->|conditional UpdateItem| DB
  W -->|conditional UpdateItem| DB
  S3 -->|GetObjectVersion| W
  S3 -->|GetObjectVersion| T
  DB -->|Query status index| R
  P1 & P2 & P3 & R -.->|metric lines in logs| CW
```

All four functions and the agent write JSON logs and metrics to CloudWatch, and traces to X-Ray.

## Job lifecycle

```mermaid
stateDiagram-v2
  [*] --> INGESTED
  [*] --> REJECTED
  INGESTED --> DISPATCHING: dispatcher claims
  DISPATCHING --> QUEUED: publish confirmed
  DISPATCHING --> INGESTED: publish refused
  DISPATCHING --> PROCESSING: worker is faster than the confirmation
  DISPATCHING --> DISPATCHING: lease expired
  QUEUED --> PROCESSING: worker claims
  QUEUED --> DISPATCHING: message lost, lease expired
  QUEUED --> FAILED: recovered too often
  PROCESSING --> COMPLETED: result committed
  PROCESSING --> QUEUED: retryable error
  PROCESSING --> PROCESSING: lease expired, taken over
  PROCESSING --> DISPATCHING: lease expired, sent again
  PROCESSING --> FAILED: permanent error or retries used up
  REJECTED --> [*]
  COMPLETED --> [*]
  FAILED --> [*]
```

`src/shared/lifecycle.py` lists these transitions, and code that asks for any other one raises an
error. `src/shared/job_store.py` makes each change with a single conditional `UpdateItem`.

**Leases.** Every claim writes a new random `lease_token` and an expiry time. Only the token holder
may finish its step. Anyone may take the job once the lease has expired.

The values below are for the `deterministic` analyzer; the agent's are listed further down.

| State | Lease | Why that long |
|---|---|---|
| `DISPATCHING` | 2 min | Outlasts the dispatcher's 60 s timeout |
| `QUEUED` | 60 min | Outlasts all five SQS deliveries (10 min) |
| `PROCESSING` | 45 s | Outlasts the worker's 20 s timeout, and expires before SQS redelivers at 120 s |

`infra/config.py` refuses settings that break these rules.

## What happens when something fails

| Failure | Result |
|---|---|
| Dispatcher crashes after claiming | Lease expires; a later run claims it again |
| SQS refuses the message | Job returns to `INGESTED` for the next run |
| SQS times out, so the outcome is unknown | Claim is kept: the worker processes the message if it arrived, or the lease expires |
| Published, but the confirmation write fails | Job stays `DISPATCHING`, which the worker accepts |
| Worker finishes before the confirmation | The confirmation's condition fails and changes nothing |
| Same message delivered twice | The claim is refused and the message dropped |
| Two workers at once | One claim succeeds |
| Worker times out | Lease expires; SQS redelivery or the dispatcher recovers the job |
| Slow worker finishes after losing its lease | Its result is discarded |
| Retryable error on the fifth delivery | Job is `FAILED` and the message goes to the DLQ |
| Stored hash doesn't match, or claim no longer valid | Job is `FAILED` at once |
| Lost message or worker crash, three recoveries used | Job is `FAILED` |
| Agent fails, times out or answers wrongly | The worker rejects the answer and SQS retries; after five, `FAILED` |

## The agent

The worker sends the agent a job ID, a correlation ID and the location of the file. The agent then:

1. calls `read_claim`, which fetches the exact file version from S3;
2. calls `analyze_claim`, which works out facts such as the largest line;
3. calls `check_policy_rules`, which applies four fictional rules;
4. writes a short summary and lists what a person should check.

| Rule | Fails when |
|---|---|
| `amount_is_positive` | The total is zero |
| `amount_within_review_limit` | The total is over the review limit (5,000 by default) |
| `amount_not_close_to_limit` | The total is at 90% or more of the limit |
| `medical_claim_has_diagnosis` | A professional or institutional claim has no diagnosis code |

**The model writes words; code decides facts.** Amounts, rule results and `needs_investigation` come
from the tools. The worker also recalculates the total and rejects an answer that differs.

**What the model never sees:** member, payer, provider and diagnosis code. `read_claim` removes
them.

**Settings that change with the agent.** `analyzer` in `cdk.json` is `agentcore` or
`deterministic`:

| | `deterministic` | `agentcore` |
|---|---|---|
| Worker timeout | 20 s | 120 s |
| Processing lease | 45 s | 150 s |
| Visibility timeout | 120 s | 720 s |
| `QUEUED` lease | 60 min | 75 min |
| Claims per batch | 5 | 1 |
| Jobs per dispatcher run | 200 | 50 |

## Operations

| Question | Answered by |
|---|---|
| What happened to this claim? | Logs, by correlation ID |
| Where did the time go? | Traces |
| How often does it happen? | [Metrics](metrics.md) and the `ai-obs-dev-operations` dashboard |
| When should someone act? | Alarms, sent to the `ai-obs-dev-alerts` topic |
| How do we recover? | Leases and SQS retries first, then the [runbook](runbook.md) |

**The reconciler** counts unfinished jobs by state every five minutes and reports those past their expected
time. It never changes a job.

**Fault injection** (`src/shared/faults.py`) is off unless the stack is deployed to `dev` with
`--fault-injection`, and then affects only claims under `claims/incoming/fault/<name>/`.

## Ingestion outcomes

| Case | Job record | SQS message |
|---|---|---|
| Valid claim | `INGESTED` | Acknowledged |
| Invalid content, bad JSON or over 1 MiB | `REJECTED` with field paths and error codes | Acknowledged; a retry can't fix it |
| Duplicate event | Existing job unchanged; `duplicate_event` logged | Acknowledged |
| Malformed event envelope | None | Retried, then ingestion DLQ |
| S3 or DynamoDB error, or missing object | None | Retried, then ingestion DLQ |

## Correlation ID

`UUIDv5(namespace, ["s3", bucket, key, version_id])`, computed once at ingestion in
`src/shared/correlation.py`. Later functions copy it from the job or message and never create one
for a job. For a message too malformed to identify a job, it derives from the SQS message ID.

## Job record

| Written by | Attributes |
|---|---|
| Ingestion | `job_id` (key), `correlation_id`, `replay_of` (replays only), `status`, `environment`, `source_*`, `content_sha256`, `event_id`, `event_time`, `sqs_message_id`, `trace_id` (the ingestion trace), `created_at`, and claim metadata or `validation_errors` |
| Dispatcher | `dispatch_claimed_at`, `dispatch_trace_id`, `dispatch_attempts`, `queued_at`, `recovery_attempts` |
| Worker | `processing_started_at`, `processing_trace_id`, `processing_message_id`, `processing_attempts`, `processing_result`, `completed_at` |
| Any | `status_updated_at`, `lease_token`, `lease_expires_at`, `failure_code`, `failed_at` |

`processing_result` includes the **total charge amount**, which Phase 1 did not store. The claim
body, member ID and provider are still never stored in the table. With the agent, it also has an
`agent` section with the summary, rule results, investigation items, tools used and token counts.

The index `status-created-at-index` (`status`, `created_at`) finds waiting jobs without a scan.

## Permissions

| Principal | Actions | Resource |
|---|---|---|
| Ingestion role | `s3:GetObjectVersion` | `<bucket>/claims/incoming/*` |
| | `dynamodb:PutItem` | Jobs table |
| | `sqs:ReceiveMessage`, `DeleteMessage`, `GetQueueAttributes` | Ingestion queue |
| Dispatcher role | `dynamodb:Query` | Status index only |
| | `dynamodb:UpdateItem` | Jobs table |
| | `sqs:SendMessage` | Processing queue |
| Worker role | `s3:GetObjectVersion` | `<bucket>/claims/incoming/*` |
| | `dynamodb:UpdateItem` | Jobs table |
| | `sqs:ReceiveMessage`, `DeleteMessage`, `GetQueueAttributes` | Processing queue |
| | `bedrock-agentcore:InvokeAgentRuntime` | This agent only |
| Agent role | `s3:GetObjectVersion` | `<bucket>/claims/incoming/*` |
| | `bedrock:InvokeModel`, `InvokeModelWithResponseStream` | Nova 2 Lite, in the three US regions its profile uses |
| | Four `logs` actions | Its own log group |
| | Four `xray` actions | `*` (no resource-level scoping) |
| Scheduler role | `lambda:InvokeFunction` | Dispatcher only |
| Reconciler role | `dynamodb:Query` | Status index only |
| Reconciler scheduler role | `lambda:InvokeFunction` | Reconciler only |
| CloudWatch alarms | `sns:Publish` | Alert topic, from this account only |
| All four functions | `logs:CreateLogStream`, `PutLogEvents` | Their own log group |
| | `xray:PutTraceSegments`, `PutTelemetryRecords` | `*` (no resource-level scoping) |
| EventBridge | `sqs:SendMessage` | Ingestion queue and events DLQ, from this rule only |

Tests in `tests/infra` fail if any role gains another action.
