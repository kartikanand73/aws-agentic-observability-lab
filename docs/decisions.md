# Architecture decisions

All accepted 2026-12-24.

**1. The correlation ID is derived, not generated.** A random ID would differ on every retry.
Deriving it from the S3 object version makes retries, redrives and duplicates agree without a
lookup. *Consequence:* bucket versioning is required, and the namespace UUID must never change.

**2. One conditional write provides idempotency.** `PutItem` with `attribute_not_exists(job_id)` is
the only side effect, so no half-finished state exists. The Powertools idempotency utility would
add a second table for no gain. *Revisit* when a job has more than one side effect.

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
*Revisit* before Phase 2.

**9. No CDK helper Lambdas.** `event_bridge_enabled` and `auto_delete_objects` each deploy a hidden
function and role. A property override and `scripts/teardown.py` do the same jobs without them.

**10. Powertools comes from the pinned AWS layer.** It includes Pydantic, so no Docker build is
needed. *Consequence:* the layer version in `infra/config.py` and the Powertools version in
`pyproject.toml` must be updated together.

**11. Claim content never enters telemetry.** Logs carry identifiers and error codes only, and
Tracer response and error capture are off. A unit test enforces the logging part.
