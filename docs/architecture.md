# Architecture

```mermaid
flowchart LR
  U[Uploader] -->|PutObject| S3[(S3 claims bucket<br/>versioned, private)]
  S3 -->|Object Created| EB[EventBridge rule<br/>claims/incoming/*.json]
  EB --> Q[SQS ingestion queue]
  EB -.->|delivery failure| TD[Events DLQ]
  Q -->|batch up to 10| L[Lambda ingestion]
  Q -.->|5 failed receives| D[Ingestion DLQ]
  L -->|GetObjectVersion| S3
  L -->|conditional PutItem| DB[(DynamoDB jobs)]
  L --> CW[CloudWatch Logs]
  L --> X[X-Ray]
```

## Outcomes

| Case | Job record | SQS message |
|---|---|---|
| Valid claim | `INGESTED` | Acknowledged |
| Invalid content, bad JSON or over 1 MiB | `REJECTED` with field paths and error codes | Acknowledged; a retry can't fix it |
| Duplicate event | Existing job unchanged; `duplicate_event` logged | Acknowledged |
| Malformed event envelope | None | Retried, then ingestion DLQ |
| S3 or DynamoDB error, or missing object | None | Retried, then ingestion DLQ |

Only the failed messages in a batch are retried. If the function times out, the whole batch is
retried, and the conditional write makes that safe.

## Correlation ID

`UUIDv5(namespace, ["s3", bucket, key, version_id])`, computed in `src/shared/correlation.py`.
It appears in every per-claim log line, in DynamoDB (`correlation_id` and `job_id`) and as an
X-Ray annotation. For a malformed event there is no object to identify, so it derives from the
SQS message ID instead.

## Job record

`job_id` (partition key), `correlation_id`, `status`, `environment`, `source_bucket`,
`source_key`, `source_version_id`, `source_size_bytes`, `content_sha256`, `event_id`,
`event_time`, `sqs_message_id`, `trace_id`, `created_at`; for valid claims also `claim_id`,
`claim_type`, `schema_version`, `line_count`; for rejected claims `validation_errors`.

The claim body, member ID and amounts are not stored.

## Permissions

| Principal | Actions | Resource |
|---|---|---|
| Lambda role | `s3:GetObjectVersion` | `<bucket>/claims/incoming/*` |
| Lambda role | `dynamodb:PutItem` | Jobs table |
| Lambda role | `sqs:ReceiveMessage`, `DeleteMessage`, `GetQueueAttributes` | Ingestion queue |
| Lambda role | `logs:CreateLogStream`, `PutLogEvents` | This function's log group |
| Lambda role | `xray:PutTraceSegments`, `PutTelemetryRecords` | `*` (no resource-level scoping) |
| EventBridge | `sqs:SendMessage` | Ingestion queue and events DLQ, from this rule only |

`tests/infra/test_stack.py` fails if the role gains any other action.
