# Architecture decisions

## Phase 1 (accepted 2026-12-24)

**1. The correlation ID is derived, not generated.** A random ID would differ on every retry.
Deriving it from the S3 object version makes retries, redrives and duplicates agree without a
lookup. *Consequence:* bucket versioning is required, and the namespace UUID must never change.

**2. One conditional write provides idempotency.** `PutItem` with `attribute_not_exists(job_id)` is
the only side effect, so no half-finished state exists. The Powertools idempotency utility would
add a second table for no gain. *Revisited in Phase 2:* see 12.

**3. A duplicate means the same object version.** Uploading a file again creates a new version and
a new job, even if the bytes match. Two files with the same `claim_id` are also two jobs.
`content_sha256` is stored so content-level matching can be added later.

**4. Invalid claims are recorded, not dead-lettered.** Retrying bad data wastes receives and mixes
data problems with system problems. The DLQ is reserved for messages that need an operator.

**5. SQS sits between EventBridge and Lambda.** It adds buffering, batch-level failure handling and
a concurrency limit. *Consequence:* delivery is at least once and unordered.

**6. There are two DLQs.** One holds messages Lambda could not process; the other holds events
EventBridge could not deliver. The causes and fixes differ.

**7. AWS-managed encryption.** SSE-S3, SSE-SQS and the DynamoDB AWS-owned key encrypt everything at
no key cost. *Revisit* with a customer-managed KMS key before any real data: it adds key-level
access control and audit, and needs a key policy that lets EventBridge use the key.

**8. Powertools Tracer sits behind one module.** Tracer wraps the AWS X-Ray SDK, whose support ends
on 2027-02-25. Only `src/shared/tracing.py` imports it, so moving to OpenTelemetry is local.
*Phase 2* kept it so all three functions trace the same way;
move before that date.

**9. No CDK helper Lambdas.** `event_bridge_enabled` and `auto_delete_objects` each deploy a hidden
function and role. A property override and `scripts/teardown.py` do the same jobs without them.

**10. Powertools comes from the pinned AWS layer.** It includes Pydantic, so no Docker build is
needed. *Consequence:* the layer version in `infra/config.py` and the Powertools version in
`pyproject.toml` must be updated together.

**11. Claim content never enters telemetry.** Logs carry identifiers and error codes only, and
Tracer response and error capture are off. A unit test enforces the logging part.

## Phase 2 (accepted 2026-12-25)

**12. DynamoDB decides every race.** Each state change is one conditional update naming the states it
accepts. There are no locks to clean up. *Consequence:* the table is the truth and a message is only
a hint, so a duplicate or stale message can be dropped.

**13. Claims are leases with random tokens.** A crashed owner can't release anything, so ownership
must expire. The token stops a slow worker from overwriting whoever replaced it.

**14. Claim, publish, confirm; no transaction.** DynamoDB and SQS can't commit together, so the order
is chosen so that every gap is recoverable. Publishing before claiming would let two runs send the
same job. DynamoDB Streams would remove the gap but also the schedule this phase needs.

**15. An unclear publish is not treated as a failure.** Releasing the job after a timeout could
cause a second send while the first message is live. Waiting for the lease costs a few minutes and
avoids that.

**16. The worker accepts `DISPATCHING`.** Otherwise a fast worker, or a failed confirmation, would
reject good messages.

**17. A status index, not a scan.** Cost follows waiting jobs, not all jobs. *Consequence:* `status`
has few values, so one value concentrates writes. *Revisit* near 1,000 writes per second per status
by adding a shard suffix to the key.

**18. Messages are sent one at a time.** A batch call would be cheaper, but individual calls give each
job its own trace span and an unambiguous success or failure.

**19. Analysis sits behind `ClaimAnalyzer`.** The worker owns leases, retries, tracing and storage.
The Phase 3 AgentCore adapter only has to turn a claim into a result, and is chosen in one function,
`build_analyzer`. *Consequence:* an agent call that can outlast 20 seconds needs a longer timeout,
lease and visibility timeout together; the configuration check enforces that.

**20. The final failed delivery marks the job `FAILED`.** Without this, the message would sit in the
DLQ while the table still said the job was pending.

**21. Phase 2 lives in the same stack.** The specification asked for it, and it keeps references
simple. New resources sit under one `Processing` construct, so Phase 1 logical IDs are unchanged
and nothing was replaced.

## Phase 3 (accepted 2026-12-25)

**22. The agent replaces one step, not the pipeline.** It sits behind `ClaimAnalyzer`, so leases,
retries, duplicates and the single committed result work exactly as before.

**23. Code decides facts; the model writes words.** Whether a claim needs a look is set by the rules.
The model can't hide a failed rule or raise an alarm when all passed. *Consequence:* the model's value
here is the summary and the wording of what to check.

**24. Tools take no arguments.** The request fixes which claim is read. Neither the model nor text
inside a claim can point a tool at another file.

**25. The worker checks the agent.** It recalculates the total and compares claim ID, type, line count
and limit. A mismatch is retried like any other failure. There is no silent fallback to arithmetic,
because that would hide a broken agent.

**26. Private details never reach the model.** Not sending them is stronger than redacting them later.
Prompts, tool data and answers are also redacted from traces.

**27. The correlation ID is the AgentCore session ID.** The agent's own tooling can then be searched
with the same ID. The agent keeps no memory, so a retry in the same session starts clean.

**28. One claim per worker invocation.** A slow agent call can't hold up other claims, and each claim
gets its own trace. *Consequence:* more Lambda invocations.

**29. No automatic SDK retry on the agent call.** A slow call may still be running, and a second one
costs money. SQS retries later instead. *Remaining risk:* a crash after the agent answers but before
the result is saved pays for a second call. Tools are read-only, so nothing else happens twice.

**30. Nova 2 Lite through the US inference profile.** It is inexpensive and supports tools.
*Consequence:* a request can run in Ohio or Oregon as well as Virginia. Review this before using real
data.

**31. An on/off switch.** Set `analyzer` to `deterministic` and deploy to return to Phase 2 behavior.

## Phase 4 (accepted 2026-12-25)

**32. The reconciler only reports.** Leases already recover jobs. A second component changing the same jobs
would create races that decision 12 removed. *Consequence:* its value is the question nobody else asks:
is recovery happening?

**33. One stale check is not an alarm; two are.** A crashed job is expected to look stale once, until the
next dispatcher run. Alarming on that would teach people to ignore it.

**34. Someone must notice silence.** Errors can't be counted if nothing runs. The two `not-running` alarms are
the only ones that treat missing data as a problem. They count silence as zero with `FILL`: CloudWatch looks
back over five periods when data is missing, so old healthy points kept the first version quiet too long.

**35. A metric has one publisher and one meaning.** `src/shared/metric_catalog.py` defines them, and the
dashboard, alarms, tests and docs use it. Asking for a metric from the wrong service fails the build.

**36. A metric must never fail a claim.** Errors while publishing are logged and ignored.

**37. `FAILED` stays final; replay makes a new job.** Reopening a failed job would erase the evidence and
need new transitions. A copy goes through the normal pipeline and links back.

**38. Faults are chosen by folder, behind a switch.** Three things must be true: the environment is `dev`,
the stack was deployed with `--fault-injection`, and the claim is under `claims/incoming/fault/`. Where
possible a fault causes a real AWS error, not a simulated one.

**39. No price is better than a wrong price.** A model without a verified price gets no cost figure.

**40. Keep the X-Ray SDK for now.** *Replaced by decision 46.*

**41. Alert subscriptions live outside CDK.** An email address doesn't belong in the repository, and a
deployment must not silently remove someone's alerts.

**42. A job and its history change in one transaction.** Neither can exist without the other. Workers need
`GetItem` for this, but no role can update or delete history. Records expire after 30 days.

**43. Failed sends are treated by kind.** Definite failures release the job with a growing, partly random delay.
Unclear ones keep the lease, because the message may have arrived. After 8 attempts the job is `FAILED`.

**44. The check for missing uploads only reports.** A person starts recovery, which uses the normal queue. Automatic
recovery could repeat whatever caused the loss.

**45. The worker recomputes the agent's facts.** Totals, rules, flags and tool results must match exactly. The
model's wording can't be proven, so unknown numbers in it raise a metric and refuse nothing.

**46. All Lambdas use OpenTelemetry, with the X-Ray SDK as the way back.** The switch is one setting per function.
Traces still go to X-Ray and CloudWatch, with no new permissions.

**47. Links connect a claim's traces; they are not joined.** The work waits up to five minutes between steps, so one
trace would show a false long operation.

**48. The dispatcher and worker accept slower cold starts.** The layer's fast start drops span links without an error.
Nobody waits for these functions, and the links are worth about 0.8 seconds on a cold start.
