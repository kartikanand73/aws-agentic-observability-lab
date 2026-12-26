# Phase 4 evidence

Measured on 2026-12-25 in the deployed `ai-obs-dev` environment, us-east-1. Times are UTC. Failure run:
`b6a88b81`, 23:33 to 00:47. All data is synthetic.

**Result: all ten failures were detected and handled, and 17 of 17 live checks passed.** The run also exposed a
slow alarm, which was fixed and measured again ([below](#what-the-live-run-changed)).

## Architecture

```mermaid
flowchart LR
  P[Ingestion, dispatcher, worker] & A[AgentCore agent] -->|logs with metric lines| L[CloudWatch Logs]
  P & A -->|spans| T[Traces in aws/spans]
  R[Reconciler, every 5 min<br/>read-only] -->|stale jobs, jobs by state| L
  L --> M[Metrics] --> D[Dashboard]
  AWS[Lambda, SQS, DynamoDB,<br/>Scheduler, AgentCore metrics] --> D
  M & AWS --> AL[21 alarms] --> SNS[SNS topic] --> O[Operator] -->|runbook, replay| P
```

| Capability | Question answered |
|---|---|
| Logging | What happened? |
| Tracing | Where did it happen? |
| Metrics | How often does it happen? |
| Alerting | When should someone act? |
| Recovery | How do we return to normal? |

- **Metrics catalog:** [metrics.md](metrics.md) (27 metrics)
- **Alarm catalog and responses:** [runbook.md](runbook.md#alarms) (21 alarms)
- **Dashboard:** `ai-obs-dev-operations`, defined in `infra/observability.py`. An alarm summary, then 29 charts in
  four sections: business operations, infrastructure, AgentCore, workflow reliability. Each is labeled **[AWS]**
  (published by the service) or **[App]** (published by our code).

## How it was released

31 resources were added and 4 updated in place. **Nothing was replaced or removed, and no existing role gained a
permission.** New access: the reconciler may query the status index, its schedule may start it, and CloudWatch
may publish to the alert topic. Fault injection was off for the first deployment, on for the experiments, and
off again afterwards.

## The ten live failures

Every row below happened in AWS. "Injected" means our code provoked it for one test claim; the error itself still
came from AWS unless noted.

| # | Failure | How it was caused | Expected | What happened |
|---|---|---|---|---|
| 1 | Invalid claim | File without a claim ID | Rejected, never dispatched | `REJECTED` 2.4 s after the upload |
| 2 | Duplicate event | Same S3 event sent again | Ignored | `duplicate_event`; still one job and one result |
| 3 | Publication failure | Injected: empty message, refused by SQS (`MissingParameter`) | Released, sent by the next run | Sent 5 minutes later, completed |
| 4 | Worker timeout | Injected: worker hangs until Lambda stops it at 120 s | Lease ends, dispatcher recovers it | Taken over at 23:38:07, completed 5 s later. The original message arrived at 23:45 and was ignored |
| 5 | Agent invocation failure | Injected: call to an agent endpoint that doesn't exist | Retried | Completed on the second attempt, 12 minutes later |
| 6 | Agent tool failure | Injected: `read_claim` asks S3 for a version that doesn't exist | Answer refused, retried | `claim_unavailable`, then completed |
| 7 | Invalid agent response | Injected and simulated: the agent adds 1 to the total | Worker refuses it, retried | Refused, then completed with the right total |
| 8 | Abandoned lease | Injected: worker process exits while holding the lease | Reported stale, then recovered | Reported twice as `expired`; the worker took it over when SQS redelivered |
| 8b | Dispatcher outage | Schedule disabled for 26.7 minutes | Jobs wait safely; alarms fire | Reported `abandoned` three times; completed within a minute of the restart |
| 9 | Dead-letter delivery | Injected: experiment 5 on every attempt. Separately, a malformed event | `FAILED`, then dead-lettered | Five attempts in 48 minutes, dead-lettered at 62 minutes. Malformed event: dead-lettered in 11 |
| 10 | Recovery and replay | `replay_job` on the job from 9 | New linked job completes; old one unchanged | Completed in 4 min 43 s; the failed job is still `FAILED` |

Experiments 4 and 8 show **two independent recovery paths**: the dispatcher finding an expired lease, and SQS
redelivering the message. With the dispatcher stopped, the second still worked.

### IDs

| Experiment | Correlation ID | Ingestion trace | Latest dispatch trace | Latest worker trace |
|---|---|---|---|---|
| 1 Invalid claim | `348ef190-0341-5dd4-9376-4e2a48dea587` | `1-6b2efd2e-af6131eb948bf8e4e6191254` | none | none |
| 2 Duplicate event | `1bc558e7-5e4b-5006-9032-7feda30af26a` | `1-6b2efd2f-ef457efe178fef4a208fd4d7` | `1-6b2efd33-493c5e5f5b30f3b41bcdab81` | `1-6b2efd35-d41d41c9bc272887782b3357` |
| 3 Publication failure | `0cd92cf8-7ca2-5c90-9001-3081d4cc8444` | `1-6b2efd2f-af8aee6e59dac6a16b6e45e1` | `1-6b2efe5f-750df4ef0475eebe3cc2e991` | `1-6b2efe5f-c62bb54c312d55c7abf9301f` |
| 4 Worker timeout | `906505df-b0da-55f2-b21d-ce49cff029ee` | `1-6b2efd2f-af8aee6e59dac6a16b6e45e1` | `1-6b2efe5f-750df4ef0475eebe3cc2e991` | `1-6b2efe5f-dd21b131bc8c40174e1140dc` |
| 5 Agent invocation failure | `b8b1954d-3898-5abc-8a2d-5ab4260da633` | `1-6b2efd2f-1f93612ca73318567585413d` | `1-6b2efd33-493c5e5f5b30f3b41bcdab81` | `1-6b2f0005-11a500696cca4434bc3db3f2` |
| 6 Agent tool failure | `0cf9e73a-56e6-57d0-8d0c-728653d86789` | `1-6b2efd2f-af8aee6e59dac6a16b6e45e1` | `1-6b2efd33-493c5e5f5b30f3b41bcdab81` | `1-6b2f0005-0a1b4aea881a249e2789172c` |
| 7 Invalid agent response | `b8682a6f-010a-5a16-880f-0b2d1996a5c5` | `1-6b2efd2f-1f93612ca73318567585413d` | `1-6b2efd33-493c5e5f5b30f3b41bcdab81` | `1-6b2f0008-beae7de14f30e3a2b151f241` |
| 8 Abandoned lease | `f994abb0-f740-581a-96c3-3afd9eee2483` | `1-6b2efe6b-8d27b7084df5681133cb25e1` | `1-6b2eff8b-7e5e63256696ad8f638b906c` | `1-6b2f025b-b5d57b20b8e8bf6680fe1362` |
| 8b Dispatcher outage | `fbcee956-ff43-5e15-934b-63bbf3ba59ac` | `1-6b2eff95-2a1b78cccb8a53b175098756` | `1-6b2f05fc-2f1471e65c4e068625e991dc` | `1-6b2f05fe-bee3fed49c2fef5fc8a5cbda` |
| 9 Dead-letter delivery | `19b220c8-67eb-50d5-aac3-64029c183462` | `1-6b2efd2f-2fdeac8b2481d6bfb416d0c1` | `1-6b2efd33-493c5e5f5b30f3b41bcdab81` | `1-6b2f0875-1949fb3539974097d2d08bc1` |
| 10 Replay | `a8c4563b-9858-53be-9aeb-3bf9ff99d04e` | `1-6b2f0be5-f8d0baf388d4546537ad38f5` | `1-6b2f0cf8-2b7ad0a24db634dc2d415ac7` | `1-6b2f0cf8-71db9a6af682964b6161f62b` |

### One failure in the logs

Experiment 4, all found with one correlation ID:

```text
23:33:09 dispatcher   job_queued
23:33:10 processor    processing_started      receive_count=1
23:33:10 processor    fault_injected          fault=worker-timeout
         (Lambda stops the function after 120 s; nothing more can be logged)
23:38:07 dispatcher   lease_recovered         previous_status=PROCESSING
23:38:08 processor    processing_started
23:38:12 claim-agent  agent_completed         estimated_model_cost_usd=0.00242187
23:38:12 processor    job_completed
23:45:11 processor    duplicate_delivery      current_status=COMPLETED
```

### Metrics generated

| Experiment | Metrics beyond a normal job's |
|---|---|
| 1 | `ClaimsRejected` 1 |
| 2 | `DuplicateEvents` 1 |
| 3 | `PublishFailures` 1 |
| 4 | `JobsRecovered` 1 (dispatcher), `DuplicateProcessingAttempts` 1 |
| 5 | `AgentFailures` 1 of 2 calls |
| 6 | `AgentFailures` 1, `ToolFailures` 1; $0.0011 spent on the failed run |
| 7 | `AgentFailures` 1; $0.0024 spent on the refused answer |
| 8 | `JobsRecovered` 1 (worker), `StaleJobs` |
| 9 | `AgentFailures` 5, `JobsFailed` 1, `JobsCompleted` 0 |

**The numbers are right.** Every count, token and cost metric in CloudWatch (22 series) equals the sum of the metric
lines in the logs. Eleven claims received = 1 rejected + 9 completed + 1 failed.

### Alarms and notifications

A temporary queue subscribed to the topic received **26 notifications: 13 alarms and 13 recoveries**. No email
address was subscribed, so email delivery was not tested.

| Alarm | Fired | Cleared | Cause |
|---|---|---|---|
| `agent-failures` | 23:34, 23:46, 23:58, 00:22 | After each | 5, 6, 7 and 9 |
| `processor-errors` | 23:36, 23:44 | 23:39, 23:49 | 4 and 8 |
| `ingestion-dlq-not-empty` | 23:44 | 00:43 | Malformed event |
| `stale-jobs` | 23:55 | 00:15 | 8 and 8b |
| `end-to-end-latency` | 23:56 | 00:26 | 8 and 8b |
| `processing-queue-age` | 00:05 | 00:15 | 9: retrying for over 30 minutes |
| `dispatcher-not-running` | 00:09 | 00:11 | 8b |
| `jobs-failed` | 00:22 | 00:27 | 9 |
| `processing-dlq-not-empty` | 00:35 | 00:43 | 9 |

Nine of the 21 alarms were seen firing. The other 12 (throttles, agent latency, events DLQ, queue age for
ingestion, errors in the other functions, reconciler not running) are checked by configuration tests only.

### Live and local

| Demonstrated in AWS | Tested locally only |
|---|---|
| Everything in the table above | Unclear SQS send (timeout after the message was accepted) |
| Trace header through SQS and AgentCore | Used-up recovery attempts; a lease with no end time |
| Notification delivery to a subscriber | A late result from a slow worker being discarded |
| | OpenTelemetry's trace headers on SQS and AgentCore requests |

## What the live run changed

1. **An alarm that was slow to notice silence.** `dispatcher-not-running` was designed for about 15 minutes and took
   **26.6**. When data is missing, CloudWatch looks back over more periods than configured, and old healthy
   points kept it at OK. It now counts silence as zero. **Measured again: 12.2 minutes.**
2. **Metrics that grew with every claim.** Strands' built-in metrics carry an ID per tool call: 460 series after 23
   agent runs. They are off, and the next 28 runs added none.
3. **Two recovery paths, not one.** The first plan for experiment 8 assumed a crashed job waits for the dispatcher.
   SQS redelivery recovers it too, so the dispatcher outage became its own experiment (8b).
4. **A test that hid good data.** The Phase 3 test began skipping metric lines and dropped spans as well, because
   both have an `_aws` field. The traces were complete; the test was corrected.

## Measured performance

28 normal claims in two bursts, just before the failure run, read from the CloudWatch metrics:

| Stage | P50 | P95 | P99 |
|---|---|---|---|
| Upload to job recorded | 1.6 s | 3.6 s | 4.0 s |
| Waiting for the 5-minute schedule | 92.7 s | 285.4 s | 289.8 s |
| Waiting in the queue | 12.5 s | 33.3 s | 34.8 s |
| Agent call | 4.4 s | 6.9 s | 7.3 s |
| Worker, agent call included | 4.4 s | 7.0 s | 7.4 s |
| **Upload to result** | **109.0 s** | **301.0 s** | **303.1 s** |

**Most of the time is the schedule, by design.** The agent is about 4% of a typical claim. Queue time comes from bursts:
at most five claims are analyzed at once.

## Cost

| Figure | Value | How |
|---|---|---|
| **Estimated model cost** | About $0.0024 per normal claim | Tokens x $0.33 and $2.75 per million, from the AWS Price List API, effective 2026-12-01, `us` inference profile |
| **Failure run, 10 valid claims** | $0.0254, of which $0.0035 bought no result | `EstimatedModelCost` |
| **Measured runtime use, 4 hours** | 0.092 vCPU-hours and 1.98 GB-hours for about 76 agent runs: $0.027 to $0.053 | AgentCore metrics x AWS list price; may still be missing the last hour |
| **Billed AgentCore cost** | Not available yet | Cost Explorer lags about a day: `scripts.cost_report --billed` |

**Model cost is not total cost.** Runtime, Lambda, logs, metrics and alarms are billed separately. AgentCore's
runtime metric does not say which of AWS's three price variants applies, so its cost is a range.

## Dashboard after the failure run

![First half of the dashboard](images/phase-4-dashboard-1.png)

![Second half of the dashboard](images/phase-4-dashboard-2.png)

Rendered by CloudWatch from the live dashboard, 22:00 to 00:47. The console shows the "in this time range" charts
as single numbers. Most points are isolated because claims arrive in bursts.

## Tests

| Check | Result |
|---|---|
| Unit, agent and infrastructure tests | 202 pass (152 before Phase 4) |
| Lint, strict types, cdk-nag security scan | Pass |
| Failure experiments, live | 17 of 17 |
| Dispatcher outage timing after the fix, live | 2 of 2 |
| Phase 1 regression, live, final version (without its slow DLQ check) | 8 of 8 |
| Phase 3 regression, live, final version | 13 of 13 |

The Phase 2 live test was not repeated, because it needs the agent switched off. Its unit tests pass, and the
experiments above cover its crash, retry, duplicate and recovery cases in AWS.

The 152 earlier tests are kept. Five of them count or list the stack's resources, so their expected numbers now
include Phase 4's; the behavior they check is unchanged.

## Practices demonstrated

1. Separate **outcomes** from **attempts**, and publish outcomes only after they are committed.
2. Keep IDs in logs and traces, and **low-cardinality** values in metrics.
3. Alarm on **silence**, not only on errors, and test that alarm by stopping something.
4. Alarm on **recovery that isn't happening**, not on every failure that heals itself.
5. Give every alarm a **runbook entry**, and check in tests that it exists.
6. Keep **one** component in charge of recovery. Watching it is a separate job.
7. **Verify the agent's answer** before saving it, and count refused answers as failures.
8. Count tokens for **failed** runs too: they are billed.
9. Name the source and date of every price, and never call model cost the total.
10. Practice failures in the real environment. The slow alarm above passed every local test.

## Known limitations

1. **Nobody is notified until someone subscribes.** See the [runbook](runbook.md#get-notified-by-email).
2. **Small sample.** These figures come from tens of claims, not production load.
3. **One count can be lost** if a function dies between saving a job and writing its metric line.
4. **A lost queue message takes 75 minutes to look stale**, because the `QUEUED` lease must outlast all retries.
5. **The scheduler chart covers the whole account's default group.** AWS offers no metric per schedule.
6. **The reconciler reads every unfinished job each run.** Fine for a backlog of thousands; beyond that, count with
   a stream or a sample.
7. **A job's stored cost covers its accepted answer only.** Failed attempts are in the metric and logs.
8. **Lambda functions still use the X-Ray SDK**, supported until 2027-02-25. See
   [the evaluation](tracing.md#moving-the-lambda-functions-to-opentelemetry).
9. **Replay copies the claim**, so it counts again in `ClaimsReceived`.
