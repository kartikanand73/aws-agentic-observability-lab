# Phase 5 evidence

**Status: in progress.** Measured on 2026-12-26 in `ai-obs-dev`, us-east-1. Times are UTC. All data is
synthetic. Terraform is planned but not applied. The
evidence export and teardown scripts have not been run. Alarms are switched off since 2026-12-28 to save cost.

**Result: 47 of 47 live checks passed**: 13 for the new features (run `bb2da2db`), 13 for the agent (run
`98e00a47`), and 21 after the move to OpenTelemetry (runs `94031c9e` and `8e2fc0d6`).

| Capability | Status | Proof |
|---|---|---|
| Job history, one record per state change | Live AWS verified | 5 records matched the job's own count; no claim content |
| Worker recomputes facts, rules and tool results | Live AWS verified | 9 agent answers accepted, 0 refused |
| Worker refuses wrong answers | Locally tested | 11 kinds of wrong answer |
| Missing-upload detection and recovery | Live AWS verified | See below |
| Missing-upload alarm and SNS delivery | Live AWS verified | `ALARM` and `OK` both delivered |
| Dispatch retry limit, growing delays, final failure | Locally tested | Not yet triggered in AWS |
| Alarm for repeated send failures | Locally tested | Deployed, never fired in AWS |
| All four Lambdas on OpenTelemetry | Live AWS verified | See [below](#opentelemetry) |
| Span links between the three traces of a claim | Live AWS verified | All 14 claims in one dispatcher run linked to their own upload |
| Switching back to the X-Ray SDK | Locally tested | Each step of the move ran both libraries side by side |
| Numbers in the model's text match known facts | Live AWS verified | 0 unsupported; this is a check, not a guarantee |

## A lost upload, found and recovered

The test switched off the EventBridge rule, uploaded a claim, and switched the rule on again.

| Time | Event |
|---|---|
| 16:09:07 | Claim uploaded; no event was sent |
| 16:25:38 | Alarm fired, 16.5 minutes later. 15 of those are the deliberate grace period |
| 16:25:47 | Claim sent through the normal ingestion queue again |
| 16:30:38 | Claim already completed; alarm cleared |

This also set off `end-to-end-latency`, correctly: the lost claim took 17.7 minutes from upload to result,
over the 15-minute limit.

## OpenTelemetry

The functions moved in three steps, each checked in AWS before the next. In every trace, the application's spans sit
inside Lambda's own trace with one span per AWS call. All 23 alarms stayed OK and no errors were logged.

| Function | Mode | Cold start before | after | Warm run before | after | Most memory before | after |
|---|---|---|---|---|---|---|---|
| Ingestion | fast | 649 ms (6) | 906 ms (5) | 103 ms (4) | 56 ms (12) | 126 MB | 135 MB |
| Dispatcher | full | 631 ms (1) | 1,401 ms (1) | 83 ms (28) | too few | 118 MB | 143 MB |
| Worker | full | 685 ms (5) | 1,465 ms (5) | 4,586 ms (5) | 4,401 ms (10) | 131 MB | 154 MB |
| Reconciler | fast | 468 ms (1) | 700 ms (1) | 367 ms (27) | 362 ms (4) | 115 MB | 124 MB |

Medians, with the number of runs in brackets. These are small samples: they show that cold starts got slower, most of all
in full mode, but the warm differences are within normal variation. The dispatcher had only two comparable warm
runs, and one of them handled 14 claims. No function has a waiting user. If all three were cold, a claim would finish
about 1.8 seconds later.

Measure again with `scripts.latency_report`.

## Agent calls and cost

24 of the 100 calls allowed for Phase 5. At about 6,200 input and 140 output tokens each, that is about $0.06 for the
model at list price. This excludes AgentCore runtime, logs and other AWS charges.

## Limits

These runs prove behavior, not production-scale performance.
