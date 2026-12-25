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
A Phase 3 AgentCore adapter only has to turn a claim into a result, and is chosen in one function,
`build_analyzer`. *Consequence:* an agent call that can outlast 20 seconds needs a longer timeout,
lease and visibility timeout together; the configuration check enforces that.

**20. The final failed delivery marks the job `FAILED`.** Without this, the message would sit in the
DLQ while the table still said the job was pending.

**21. Phase 2 lives in the same stack.** The specification asked for it, and it keeps references
simple. New resources sit under one `Processing` construct, so Phase 1 logical IDs are unchanged
and nothing was replaced.
