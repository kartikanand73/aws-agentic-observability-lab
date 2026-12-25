# Tracing and correlation

Active tracing is on for all three functions. One claim normally produces **three separate traces**:

| Function | Main span | Spans inside it |
|---|---|---|
| Ingestion | `ingest_claim` | S3 `GetObject`, DynamoDB `PutItem` |
| Dispatcher | `dispatch_job` | `claim_job`, `publish_job`, `confirm_dispatch` (and `query_jobs` once per page) |
| Worker | `process_job` | `claim_job`, `load_claim`, `analyze_claim`, `save_result` |

**The agent adds no fourth trace.** The worker waits for its answer, so it is one continuous piece of
work. The worker's trace header goes with the call, and the agent's spans join the worker's trace:

```text
process_job                                  worker
  invoke_agent                               worker, waiting
    POST /invocations                        AgentCore
      invoke_agent claims-analysis-agent     the Strands agent
        chat                                 one per model call
        execute_tool read_claim
        execute_tool analyze_claim
        execute_tool check_policy_rules
```

The Lambda functions use the X-Ray SDK and the agent uses OpenTelemetry (ADOT). They meet in
`aws/spans` because both understand the same trace header.

The traces of the three functions are not joined into one, because the work is not continuous: a job waits up to five minutes in
DynamoDB, and a new schedule event, unrelated to the upload, starts the next step. Reusing the old
trace ID would show a false five-minute operation.

## What AWS does and what this application does

| Automatic (Lambda, SQS, Powertools) | Explicit (our code) |
|---|---|
| Starts a trace for each invocation | Computes the correlation ID at ingestion and carries it in the job and message |
| Times each AWS SDK call | Names the business spans above |
| Adds the trace header to `SendMessage`; SQS delivers it as `AWSTraceHeader` | Reads that header and logs it as `upstream_trace_id` |
| Marks the worker's trace as linked to the sender's | Saves `trace_id`, `dispatch_trace_id` and `processing_trace_id` on the job |
| Adds the current trace ID to each log line | Adds `correlation_id`, `ingestion_trace_id` and `dispatch_trace_id` as searchable annotations |

**Across the schedule**, nothing is automatic: EventBridge Scheduler and DynamoDB carry no trace
context. Only the saved IDs connect ingestion to dispatch.

**Across SQS**, the worker gets its own trace, linked to the dispatcher's. In the live test all 35
worker starts received the dispatcher's trace ID this way, and AWS marked the worker segments
`linking: true`. The X-Ray SDK used here has no API for adding custom links, so ingestion is
connected by annotation instead. OpenTelemetry supports custom span links.

## Finding the traces

With CloudWatch Transaction Search on (as in this account), select `aws/spans` in Logs Insights.

**All traces for one claim**

```text
filter attributes.correlation_id = "<id>"
| stats min(@timestamp) as first_seen by resource.attributes.service.name, name, traceId
| sort first_seen asc
```

**Everything started by one ingestion trace**

```text
fields @timestamp, resource.attributes.service.name, name, traceId, durationNano / 1000000 as ms
| filter attributes.ingestion_trace_id = "1-<ingestion trace id>"
| sort @timestamp asc
```

**Inside one trace** (remove the leading `1-` and the dashes from the trace ID)

```text
fields @timestamp, name, durationNano / 1000000 as ms
| filter traceId = "<32 characters>" and ispresent(durationNano)
| sort startTimeUnixNano asc
```

In that mode the X-Ray API and trace map show only the indexed share of traces (1% by default), so an
empty result there does not mean tracing is broken. Check the mode with:

```sh
aws xray get-trace-segment-destination --region us-east-1
```

If it says `XRay`, use this filter in the X-Ray console instead:

```text
annotation.correlation_id = "<id>"
```

## Limits

**Use the correlation ID, not the trace ID, to follow a claim end to end.** X-Ray adds timing
detail but has gaps:

1. **The uploader's trace should be expected to stop at S3.** EventBridge passes on a trace header
   only for events sent through `PutEvents` with trace context. S3 documents propagation to Lambda,
   SQS and SNS, not EventBridge. A new trace starts at Lambda.
2. **A trace covers a batch, not a claim.** One invocation can handle several jobs, and one
   dispatcher trace covers every job in that run. Use the per-job spans to separate them.
3. **Retries create new traces.** The job stores only the latest dispatch and processing trace IDs.
   Earlier attempts are in the logs, under the same correlation ID.
4. **Traces are sampled.** Some claims will have none, and Lambda does not let you configure the
   sampling rate per function. Logs are not sampled. An error during a span is recorded in the trace
   with its exception, which never contains claim values.
5. **S3, EventBridge and SQS wait time is not in the Lambda trace.** Use the
   `scheduling_wait_ms` and `queue_wait_ms` log fields.
6. **The X-Ray SDK is near end of support** (2027-02-25). See decision 8.

Sources:
- [EventBridge and X-Ray](https://docs.aws.amazon.com/eventbridge/latest/userguide/eb-xray-integ.html)
- [S3 and X-Ray](https://docs.aws.amazon.com/xray/latest/devguide/xray-services-s3.html)
- [X-Ray SDK support timeline](https://docs.aws.amazon.com/xray/latest/devguide/xray-daemon-eos.html)
