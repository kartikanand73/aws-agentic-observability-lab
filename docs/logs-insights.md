# CloudWatch Logs Insights queries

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
