# Phase 5 evidence

**Status: part 1 only.** Measured on 2026-12-26 in `ai-obs-dev`, us-east-1. Times are UTC. All data is
synthetic. OpenTelemetry for the Lambdas, Terraform, GitHub Actions, and evidence export are not built yet.

**Result: 26 of 26 live checks passed**, 13 for the new features (run `bb2da2db`) and 13 for the agent (run
`98e00a47`). 291 local tests passed.

| Capability | Status | Proof |
|---|---|---|
| Job history, one record per state change | Live AWS verified | 5 records matched the job's own count; no claim content |
| Worker recomputes facts, rules and tool results | Live AWS verified | 9 agent answers accepted, 0 refused |
| Worker refuses wrong answers | Locally tested | 11 kinds of wrong answer |
| Missing-upload detection and recovery | Live AWS verified | See below |
| Missing-upload alarm and SNS delivery | Live AWS verified | `ALARM` and `OK` both delivered |
| Dispatch retry limit, growing delays, final failure | Locally tested | Not yet triggered in AWS |
| Alarm for repeated send failures | Locally tested | Deployed, never fired in AWS |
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

## Agent calls and cost

9 of the 100 calls allowed for Phase 5. About 56,000 input and 1,200 output tokens, or about $0.02 for the model
at list price. This excludes AgentCore runtime, logs and other AWS charges.

## Limits

These runs prove behavior, not production-scale performance.
