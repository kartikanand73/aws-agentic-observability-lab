# Trace propagation and its limits

Lambda active tracing is on. Each SQS record gets an `ingest_claim` subsegment annotated with
`correlation_id`. Where to look depends on an account-wide setting, which this stack does not change:

```sh
aws xray get-trace-segment-destination --region us-east-1
```

**`CloudWatchLogs`** means CloudWatch Transaction Search is on. All received spans are in the
`aws/spans` log group; query it with Logs Insights:

```text
fields @timestamp, traceId, name, durationNano / 1000000 as ms
| filter attributes.correlation_id = "<id>"
| sort @timestamp asc
```

The X-Ray API and trace map show only the indexed share of traces (1% by default), so an empty
result there does not mean tracing is broken.

**`XRay`** means classic storage. Use this X-Ray filter:

```text
annotation.correlation_id = "<id>"
```

**Use the correlation ID, not the trace ID, to follow a claim end to end.** X-Ray adds timing
detail but has gaps:

1. **The uploader's trace should be expected to stop at S3.** EventBridge passes on a trace header
   only for events sent through `PutEvents` with trace context. S3 documents propagation to Lambda,
   SQS and SNS, not EventBridge. A new trace starts at Lambda.
2. **A trace covers a batch, not a claim.** One invocation handles up to 10 messages. Use the
   per-record subsegments to separate them.
3. **Retries create new traces.** The job stores the `trace_id` of the invocation that created it.
   Earlier failed attempts appear only in the logs, under the same correlation ID.
4. **Traces are sampled.** Some claims will have none, and Lambda does not let you configure the
   sampling rate per function. Logs are not sampled.
5. **S3, EventBridge and SQS wait time is not in the Lambda trace.** Compare `event_time` with
   `created_at` on the job.
6. **The X-Ray SDK is near end of support** (2027-02-25). See decision 8.

Sources:
- [EventBridge and X-Ray](https://docs.aws.amazon.com/eventbridge/latest/userguide/eb-xray-integ.html)
- [S3 and X-Ray](https://docs.aws.amazon.com/xray/latest/devguide/xray-services-s3.html)
- [X-Ray SDK support timeline](https://docs.aws.amazon.com/xray/latest/devguide/xray-daemon-eos.html)
