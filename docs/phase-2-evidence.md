# Phase 2 evidence

Measured on 2026-12-25 against the deployed `ai-obs-dev` environment in us-east-1, run `2e1d07ca`.

## Integration test results

`scripts/integration_test_phase2.py`: **14 of 14 checks passed** in 15 minutes, using the real
five-minute schedule.

| Check | Result |
|---|---|
| Ten claims ingested | Pass |
| Eight clients claimed one job at once on the real table: exactly one won | Pass |
| The schedule completed all seven valid claims | Pass |
| Abandoned dispatch and worker leases were recovered and completed | Pass |
| Three rejected claims were left alone | Pass |
| Totals, line counts, types and threshold flags match the source files | Pass |
| Two duplicate messages were recognized | Pass |
| Duplicates left the result unchanged | Pass |
| The correlation ID appears in all three functions | Pass |
| The job records a trace ID for each function | Pass |
| The ingestion trace ID is on every log line for the job | Pass |
| A job that kept failing ended as `FAILED` after five deliveries | Pass |
| Its message reached the processing DLQ | Pass |
| No member or provider IDs in any log group | Pass |

The Phase 1 integration test was run again after deployment, without its slow DLQ check: 8 of 8
passed. Locally, 102 tests pass: the 50 from Phase 1 and 52 new ones.

## Timings

The seven valid claims from the test:

| Claim | Scheduling wait | Queue wait | Processing | End to end |
|---|---|---|---|---|
| 01 | 245.1 s | 2.4 s | 33 ms | 250.9 s |
| 02 | 245.1 s | 3.2 s | 35 ms | 251.8 s |
| 03 | 244.5 s | 2.3 s | 34 ms | 250.0 s |
| 04 | 244.6 s | 2.3 s | 26 ms | 249.9 s |
| 05 | 244.3 s | 3.1 s | 46 ms | 250.9 s |
| 06 | 244.1 s | 3.1 s | 34 ms | 249.9 s |
| 07 | 243.2 s | 2.9 s | 43 ms | 249.8 s |
| **Average** | 244.4 s | 2.8 s | 36 ms | 250.4 s |

**About 98% of the elapsed time is waiting for the schedule.** The upload landed just after one run,
so this is close to the worst case; the average wait should be about half of five minutes. Analysis
itself took 0.2 ms in the example below. The rest of the processing time is AWS calls.

One dispatcher run handled 34 jobs in 1.4 seconds, including the 16 left waiting from Phase 1.

## One claim across three functions

`03-institutional-inpatient.json`, correlation ID `93a68d82-de8a-5de2-8ec9-852a9eb4158b`:

| Time (UTC) | Function | Event | Status |
|---|---|---|---|
| 20:04:04.145 | Ingestion | `ingestion_started` | |
| 20:04:04.181 | Ingestion | `claim_ingested` | `INGESTED` |
| 20:08:08.655 | Dispatcher | `job_selected` | `INGESTED` |
| 20:08:08.662 | Dispatcher | `dispatch_claimed` | `INGESTED` to `DISPATCHING` |
| 20:08:08.675 | Dispatcher | `job_published` | |
| 20:08:08.681 | Dispatcher | `job_queued` | `DISPATCHING` to `QUEUED` |
| 20:08:10.950 | Worker | `processing_started` | `QUEUED` to `PROCESSING` |
| 20:08:10.982 | Worker | `job_completed` | `PROCESSING` to `COMPLETED` |
| 20:08:18.127 | Worker | `duplicate_delivery` | Unchanged (staged duplicate) |
| 20:08:18.237 | Worker | `duplicate_delivery` | Unchanged (staged duplicate) |

| Function | Trace ID |
|---|---|
| Ingestion | `1-6b2ecc32-b1a7be2628fbfc0d8a08636b` |
| Dispatcher | `1-6b2ecd27-044fd7b032e69b5854133c03` |
| Worker | `1-6b2ecd2a-0586bd7d0594c01b28c2fd40` |

Spans for this claim:

```text
dispatch_job                25.6 ms      process_job                41.8 ms
  claim_job                  5.9 ms        claim_job                 9.3 ms
  publish_job               12.8 ms        load_claim               24.3 ms
    sqs.SendMessage         12.5 ms          s3.GetObject           23.8 ms
  confirm_dispatch           5.7 ms        analyze_claim             0.2 ms
                                           save_result               7.0 ms
```

Sample queries are in [tracing.md](tracing.md) and [logs-insights.md](logs-insights.md). Each was run
against this data, except the X-Ray console filter, which does not apply in this account.

## Example structured logs

Lambda context fields are left out for length.

```json
{
  "level": "INFO",
  "timestamp": "2026-12-25 20:08:08,661+0000",
  "service": "ai-obs-dev-dispatcher",
  "environment": "dev",
  "event": "dispatch_claimed",
  "correlation_id": "93a68d82-de8a-5de2-8ec9-852a9eb4158b",
  "job_id": "93a68d82-de8a-5de2-8ec9-852a9eb4158b",
  "ingestion_trace_id": "1-6b2ecc32-b1a7be2628fbfc0d8a08636b",
  "xray_trace_id": "1-6b2ecd27-044fd7b032e69b5854133c03",
  "retry_count": 0,
  "previous_status": "INGESTED",
  "new_status": "DISPATCHING",
  "duration_ms": 6.2,
  "scheduling_wait_ms": 244511
}
```

```json
{
  "level": "INFO",
  "timestamp": "2026-12-25 20:08:10,982+0000",
  "service": "ai-obs-dev-processor",
  "environment": "dev",
  "event": "job_completed",
  "correlation_id": "93a68d82-de8a-5de2-8ec9-852a9eb4158b",
  "job_id": "93a68d82-de8a-5de2-8ec9-852a9eb4158b",
  "ingestion_trace_id": "1-6b2ecc32-b1a7be2628fbfc0d8a08636b",
  "dispatch_trace_id": "1-6b2ecd27-044fd7b032e69b5854133c03",
  "xray_trace_id": "1-6b2ecd2a-0586bd7d0594c01b28c2fd40",
  "sqs_message_id": "ce9979ea-e3f0-4a9d-8fcc-250b01a3d2ba",
  "receive_count": 1,
  "previous_status": "PROCESSING",
  "new_status": "COMPLETED",
  "duration_ms": 41.6,
  "exceeds_threshold": true,
  "processing_ms": 34,
  "end_to_end_ms": 249975
}
```

## Recovery, as logged

An abandoned worker, staged as `PROCESSING` with an expired lease:

```text
lease_recovered     PROCESSING  -> DISPATCHING
job_queued          DISPATCHING -> QUEUED
processing_started  QUEUED      -> PROCESSING
job_completed       PROCESSING  -> COMPLETED
```

A job whose source file version does not exist failed at 20:08, 20:10, 20:12, 20:14 and 20:16, two
minutes apart as the visibility timeout requires. It then became `FAILED` with
`receive_attempts_exhausted`, and its message moved to the DLQ.

## Known limitations

1. **Execution is at least once; the committed result is at most once.** A claim can be analyzed
   twice after a crash or a lost lease, and only one result is saved. This is harmless while
   analysis has no side effects. A Phase 3 agent that calls tools or costs money per call needs its
   own idempotency key; the `job_id` is suitable.
2. **Recovery takes time.** An abandoned worker is recovered within minutes, by SQS or the next run.
   A lost message waits for its one-hour lease.
3. **`FAILED` is final.** There is no replay command; uploading the file again creates a new job.
4. **A missing file version looks like a permission error.** S3 returns `AccessDenied` because the
   worker may not list the bucket, so the job is retried five times before it fails.
5. **The status index can be slightly behind.** The conditional claim makes that safe.
6. **The first schedule can fail during deployment.** One run, with its automatic retries, failed
   while DynamoDB was still building the new index. The next run processed everything. A new
   environment starts with the index in place and should not see this.
7. **Two dispatcher runs may overlap** if one is slow. Claims stop them from sending a job twice.
8. **Traces are separate and sampled.** See [tracing.md](tracing.md).
9. **Nothing alerts on failures yet.** Alarms were excluded from this phase.
10. **The second queue adds idle cost.** Lambda polls each empty queue about 648,000 times a month
    (measured in Phase 1), so two queues exceed the SQS free allowance of one million requests.

Worker timeouts were tested locally and by staging an expired lease in AWS. A real Lambda timeout
was not forced.

## Enterprise practices demonstrated

| Practice | Where |
|---|---|
| Business correlation ID, kept separate from technical trace IDs | Job, messages, every log line, span annotations |
| Explicit state machine with refused illegal transitions | `src/shared/lifecycle.py` |
| Optimistic concurrency and expiring leases instead of locks | `src/shared/job_store.py` |
| Failure paths designed and tested, not only the success path | `tests/unit/test_processing_pipeline.py` |
| Least privilege, with tests that fail if a role grows | `tests/infra` |
| Sensitive data kept out of telemetry, enforced by tests and checked in AWS | Logging module, live test |
| Backpressure and failure isolation | Queue, concurrency limit, partial batches, DLQ |
| Configuration that rejects unsafe combinations | `infra/config.py` |
| Replaceable analysis engine | `ClaimAnalyzer` interface |
| In-place, reviewed infrastructure change | Deployment diff: 16 added, 2 updated, 0 replaced |
| Honest observability: separate traces are linked, not faked into one | `docs/tracing.md` |
