# Runbook

What to do when an alarm fires or a claim goes missing. Replace `<id>` with the claim's correlation ID.

## Investigate one claim

**1. Find the job.** Its state tells you where to look.

```sh
aws dynamodb get-item --region us-east-1 --table-name ai-obs-dev-jobs --key "{\"job_id\":{\"S\":\"<id>\"}}"
```

| `status` | Meaning | Next step |
|---|---|---|
| No item | Never recorded | Check the ingestion and events dead-letter queues |
| `REJECTED` | The file is invalid | Read `validation_errors`; correct the file and upload it again |
| `INGESTED` | Waiting for the dispatcher (up to 5 minutes) | If longer, see [dispatcher-not-running](#dispatcher-not-running) |
| `DISPATCHING`, `QUEUED`, `PROCESSING` | In progress, or abandoned until `lease_expires_at` passes | See [what recovers by itself](#what-recovers-by-itself) |
| `COMPLETED` | Finished | Read `processing_result` |
| `FAILED` | Finished without a result; it will not retry | Read `failure_code`, then step 2 |

**2. Read its story.** In CloudWatch Logs Insights, select the four `ai-obs-dev` Lambda log groups and
the agent's log group (names are in the deploy output), then run:

```text
fields @timestamp, service, event, new_status, error_code, failure_code, condition, tool, duration_ms
| filter correlation_id = "<id>" and ispresent(event)
| sort @timestamp asc
```

**3. See where the time went.** Copy `processing_trace_id` from the job, remove the leading `1-` and the
dash, select the `aws/spans` log group, and run the last query in [tracing.md](tracing.md).

**4. Fix the cause, then replay** if the job is `FAILED`.

## Replay a failed job

```sh
uv run python -m scripts.replay_job <id> --clear-dlq
```

- It copies the exact original file version to `claims/incoming/replay/<id>/`, which starts a **new job
  with a new correlation ID**. The new job stores `replay_of`. The failed job is never changed.
- It refuses a job that is not `FAILED`, and refuses a second replay unless you add `--again`.
- `--clear-dlq` deletes that job's dead letter, so the alarm can clear. Other messages stay.

Don't use the SQS console's redrive for the **processing** queue: the job is already `FAILED`, so the
worker would ignore the message. For the **ingestion** queue, redrive is right, because no job exists yet.

## What recovers by itself

| Condition | What happens | Your part |
|---|---|---|
| One failed agent call, bad answer or S3 error | SQS delivers it again after 12 minutes, up to 5 times | None |
| SQS refuses a message | The job goes back to `INGESTED`; the next run sends it | None |
| Worker crash or timeout | After the lease (150 s) ends, the next dispatcher run takes it over, or the worker does when SQS redelivers | None |
| Lost message | The `QUEUED` lease ends after 75 minutes, then the dispatcher sends it again | None |
| Duplicate event or message | Ignored | None |
| Dispatcher stopped | Jobs wait safely, and continue when it runs again | Restart it |
| Five failed deliveries, or three recoveries used | Job is `FAILED` | Fix, then replay |
| Claim file changed or unreadable (`content_hash_mismatch`, `claim_no_longer_valid`) | Job is `FAILED` | Upload the claim again |
| Malformed upload event | Ingestion dead-letter queue | Inspect, then redrive or delete |
| Unfinished job with no `lease_expires_at` | Nothing: the dispatcher can't find it | Treat as a bug; upload the claim again |

The reconciler reports stale jobs every five minutes but never changes one. Its `condition` field:

| `condition` | Meaning |
|---|---|
| `expired` | The lease just ended; recovery is due at the next run. Normal after a crash |
| `abandoned` | Recovery is more than 10 minutes overdue, or a job waited over 15 minutes to start. Check the dispatcher |
| `unrecoverable` | Automatic recovery is used up or impossible |

## Get notified by email

```sh
aws sns subscribe --region us-east-1 --topic-arn <AlertTopicArn> --protocol email --notification-endpoint you@example.com
```

AWS emails a confirmation link; nothing is delivered until you open it. The subscription is made outside
CDK on purpose, so your address stays out of the repository and later deployments don't remove it.

**Check that delivery works.** This sets one alarm to `ALARM` by hand. You should get an alarm email, then
an OK email within a few minutes, when CloudWatch evaluates the alarm again:

```sh
aws cloudwatch set-alarm-state --region us-east-1 --alarm-name ai-obs-dev-agent-latency --state-value ALARM --state-reason "Delivery test"
```

## Alarms

Every alarm sends a message when it fires and another when it clears. Thresholds are in `AlarmSettings`
(`infra/config.py`); override them under `alarms` in `cdk.json`, for example
`"alarms": {"agent_latency_p95_ms": 20000}`, and deploy.

"No data" counts as healthy everywhere except the two `not-running` alarms, so an idle lab stays quiet.

### ingestion-dlq-not-empty
An upload event failed five times. Read the message. If the cause was temporary, redrive it; if it is
malformed, delete it.

### events-dlq-not-empty
EventBridge could not deliver to the ingestion queue. Check the queue and its policy, then upload the
claim again.

### processing-dlq-not-empty
A job used all five deliveries and is now `FAILED`. Investigate, then replay with `--clear-dlq`.

### ingestion-queue-age
Messages wait more than 5 minutes. Check ingestion errors and throttles.

### processing-queue-age
Messages wait more than 30 minutes. One retry takes 12, so this means a backlog or repeated failure.
Check agent failures and latency first.

### ingestion-errors
### dispatcher-errors
### processor-errors
### reconciler-errors
The function crashed, timed out or raised an error. Search its log group for `Task timed out` and
`Runtime.ExitError`. A handled failure of one claim does not count here, because the batch reports it to
SQS instead; look at `agent-failures` and `jobs-failed` for those.

### ingestion-throttles
### dispatcher-throttles
### processor-throttles
### reconciler-throttles
Lambda refused to start the function. Check the account's concurrency limit.

### dispatcher-not-running
### reconciler-not-running
No run for about 15 minutes. Check that the schedule is enabled:

```sh
aws scheduler get-schedule --region us-east-1 --name ai-obs-dev-dispatch --query State
```

No claim is lost while the dispatcher is down.

### agent-failures
A call failed, or the worker refused the answer. Look at `error_code` on `agent_failed` and at
`processing_error`. One failure is retried; many point to the model, the agent or permissions.

### agent-latency
The slowest calls take over 30 seconds. Open a slow trace to see whether the model, a tool or startup is slow.

### stale-jobs
Jobs stayed stale for two checks. Search for `stale_job_detected` and act on its `condition`.

### jobs-failed
At least one job ended `FAILED`. Investigate and replay.

### publish-failures
Sends to SQS failed in three periods in a row. `failure_kind` and `error_code` on `publish_failed` name the
cause. Jobs are kept and retried with growing delays, up to 8 attempts, so fix the queue or permission
first. Jobs that used every attempt are `FAILED`; replay them.

### missing-ingestions
A claim file older than 15 minutes has no job. `missing_ingestion_detected` names the file. Check the ingestion
and events dead-letter queues for the cause, then list and recover:

```sh
uv run python -m scripts.recover_missing
uv run python -m scripts.recover_missing --recover
```

### dynamodb-throttles
The jobs table or its index was throttled. See decision 17 for the index's write limit.

### end-to-end-latency
Claims take over 15 minutes. "Where the time goes" on the dashboard shows which stage.
