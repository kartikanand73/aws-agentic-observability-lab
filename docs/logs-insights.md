# CloudWatch Logs Insights queries

## Across all three functions (Phase 2)

Select all three log groups: `/aws/lambda/ai-obs-dev-ingestion`, `/aws/lambda/ai-obs-dev-dispatcher`
and `/aws/lambda/ai-obs-dev-processor`.

Counts can be low for the first few minutes. In testing, the same query returned 24 completed jobs
and then 33 soon afterwards, when the table already held 33. For an exact count, use the table.

**Trace one claim end to end**

```text
fields @timestamp, service, event, previous_status, new_status, duration_ms, receive_count
| filter correlation_id = "<id>"
| sort @timestamp asc
```

**Trace IDs for one claim**

```text
filter correlation_id = "<id>"
| stats min(@timestamp) as first_seen, count(*) as entries by service, xray_trace_id
| sort first_seen asc
```

**Failed jobs**

```text
fields @timestamp, correlation_id, service, failure_code, receive_count, xray_trace_id
| filter event = "job_failed"
| sort @timestamp desc
```

**Duplicate processing attempts**

```text
filter event in ["duplicate_event", "duplicate_delivery", "duplicate_result_discarded", "dispatch_claim_lost"]
| stats count(*) as attempts by event, service, correlation_id
| sort attempts desc
```

**Recovered leases**

```text
fields @timestamp, correlation_id, service, previous_status, new_status
| filter event = "lease_recovered"
| sort @timestamp desc
```

**Scheduling wait** (ingestion until the dispatcher claims the job)

```text
filter event = "dispatch_claimed"
| stats count(*) as jobs, avg(scheduling_wait_ms) as avg_ms, pct(scheduling_wait_ms, 95) as p95_ms, max(scheduling_wait_ms) as max_ms by bin(1h)
```

**Queue wait** (sent to SQS until the worker starts)

```text
filter event = "processing_started"
| stats count(*) as jobs, avg(queue_wait_ms) as avg_ms, pct(queue_wait_ms, 95) as p95_ms, max(queue_wait_ms) as max_ms by bin(1h)
```

**Processing latency** (worker start until the result is ready to save)

```text
filter event = "job_completed"
| stats count(*) as jobs, avg(processing_ms) as avg_ms, pct(processing_ms, 95) as p95_ms, max(processing_ms) as max_ms by bin(1h)
```

**End-to-end duration** (S3 upload until the result is ready to save)

```text
filter event = "job_completed"
| stats count(*) as jobs, avg(end_to_end_ms) / 1000 as avg_s, pct(end_to_end_ms, 95) / 1000 as p95_s, max(end_to_end_ms) / 1000 as max_s by bin(1h)
```

**All four timings, one row per job**

```text
filter event in ["dispatch_claimed", "processing_started", "job_completed"]
| stats max(scheduling_wait_ms) as scheduling, max(queue_wait_ms) as queue, max(processing_ms) as processing, max(end_to_end_ms) as end_to_end by correlation_id
| sort end_to_end desc
```

## With the agent (Phase 3)

Add the agent's log group, `/aws/bedrock-agentcore/runtimes/ai_obs_dev_claim_agent-<id>-DEFAULT`, to
the three above. The deploy script prints its exact name.

**One claim, including what the agent did**

```text
fields @timestamp, service, event, tool, new_status, duration_ms, coalesce(xray_trace_id, trace_id) as trace
| filter correlation_id = "<id>" and ispresent(event)
| sort @timestamp asc
```

**Tokens and time per agent run**

```text
filter event = "agent_completed"
| stats count(*) as runs, avg(input_tokens) as avg_input, avg(output_tokens) as avg_output, avg(duration_ms) as avg_ms, max(duration_ms) as max_ms by bin(1h)
```

**Agent failures**

```text
fields @timestamp, correlation_id, error_code, duration_ms
| filter event = "agent_failed"
| sort @timestamp desc
```

## Operations (Phase 4)

**Stale jobs found by the reconciler** (log group `ai-obs-dev-reconciler`)

```text
fields @timestamp, correlation_id, current_status, condition, recovery, overdue_seconds
| filter event = "stale_job_detected"
| sort @timestamp desc
```

**Model cost by claim, failed attempts included** (agent's log group)

```text
filter event in ["agent_completed", "agent_failed"]
| stats sum(estimated_model_cost_usd) as usd, count(*) as runs, sum(input_tokens) as input by correlation_id
| sort usd desc
```

**Failed jobs and why** (dispatcher and processor log groups)

```text
fields @timestamp, correlation_id, failure_code, receive_count
| filter event = "job_failed"
| sort @timestamp desc
```

**Which claims are behind a failure count** (processor log group)

```text
filter AgentFailures.0 > 0
| fields @timestamp, correlation_id
| sort @timestamp desc
```

## Ingestion only (Phase 1)

Log group: `/aws/lambda/ai-obs-dev-ingestion`

**Follow one claim**

```text
fields @timestamp, level, message, receive_count, sqs_message_id, xray_trace_id
| filter correlation_id = "<id>"
| sort @timestamp asc
```

**Outcomes over time**

```text
filter message in ["claim_ingested", "claim_rejected", "duplicate_event", "malformed_event", "ingestion_failed"]
| stats count(*) as events by message, bin(5m)
```

**Rejected claims**

```text
fields @timestamp, correlation_id, source_key, errors.0.field, errors.0.code
| filter message = "claim_rejected"
| sort @timestamp desc
```

**Messages being retried**

```text
filter receive_count > 1
| stats max(receive_count) as receives, latest(message) as last_event by sqs_message_id, correlation_id
| sort receives desc
```

**Failures with exception type**

```text
fields @timestamp, correlation_id, source_key, exception_name
| filter message = "ingestion_failed"
| sort @timestamp desc
```

**Batches with partial failures**

```text
fields @timestamp, function_request_id, batch_size, failed
| filter message = "batch_completed" and failed > 0
| sort @timestamp desc
```

**Duration and cold starts** (Lambda platform events)

```text
filter type = "platform.report"
| stats count(*) as invocations, avg(record.metrics.durationMs) as avg_ms,
    pct(record.metrics.durationMs, 95) as p95_ms, count(record.metrics.initDurationMs) as cold_starts
  by bin(5m)
```
