# aws-agentic-observability-lab

A small, event-driven claims pipeline in which every claim can be followed by one correlation ID
through three functions, their logs and traces, and the database. All claims are synthetic.

- **Phase 1:** upload, validate and record each claim once.
- **Phase 2:** every five minutes, dispatch waiting jobs to a worker that analyzes each claim and
  commits exactly one result, recovering from crashes along the way.

```mermaid
flowchart LR
  S3[(S3)] --> EB[EventBridge] --> Q1[SQS] --> L1[Ingestion] --> DB[(DynamoDB)]
  SCH[Scheduler<br/>5 min] --> L2[Dispatcher] --> Q2[SQS] --> L3[Worker] --> DB
  DB --> L2
```

- [Architecture, lifecycle, failure handling and permissions](docs/architecture.md)
- [Decisions](docs/decisions.md)
- [Tracing and correlation](docs/tracing.md)
- [Logs Insights queries](docs/logs-insights.md)
- [Phase 2 test evidence, limits and practices](docs/phase-2-evidence.md)

AgentCore, dashboards and alarms are not implemented.

## Prerequisites

- [uv](https://docs.astral.sh/uv/) (installs Python 3.12 if needed) and Node.js 20 or newer
- AWS credentials, for example from `aws login`
- Docker is not needed

Commands below work in PowerShell, cmd and bash.

## Test locally

```sh
uv sync
uv run pytest
uv run ruff check .
uv run mypy src infra scripts app.py
```

Tests use fake credentials and in-memory AWS services.

## Deploy

```sh
uv run python -m scripts.deploy --diff-only
uv run python -m scripts.deploy
```

The first line of output is the target account. Add `--expected-account <id>` to refuse any other.

If the account has never used CDK in us-east-1, add `--bootstrap`. By default this creates a
CloudFormation execution role with **AdministratorAccess**, shared by all CDK apps in the account
and region.

| Option | Default | Meaning |
|---|---|---|
| `--env` | `dev` | Resource prefix becomes `ai-obs-<env>` |
| `--log-retention-days` | `14` | Any value CloudWatch accepts, up to 365 |
| `--profile` | none | AWS profile |

The review threshold is `claim_review_threshold` in `cdk.json` (default `5000.00`).

Security checks (cdk-nag) run on every synth. A new finding stops the deployment.

## Integration tests

```sh
uv run python -m scripts.integration_test
uv run python -m scripts.integration_test_phase2
```

The first covers ingestion; the second waits for the real schedule and takes about 15 minutes. It
also writes four synthetic jobs to the table to stage a crash, a race and a permanent failure.

The first uploads the 10 claims, replays events, checks access controls and waits about 8 minutes for a
malformed message to reach the DLQ. Add `--skip-dlq` to skip that wait.

## Try one claim

```sh
aws s3 cp data/claims/01-professional-office-visit.json s3://<BucketName>/claims/incoming/
aws dynamodb scan --table-name ai-obs-dev-jobs --region us-east-1
```

Take `correlation_id` from the result and use it in the
[trace one claim](docs/logs-insights.md) query. The job reaches `COMPLETED` within about five minutes.

## Dead-lettered messages

Find the cause first by searching the logs for the message's `sqs_message_id`. Then:

- **Ingestion DLQ:** after fixing the cause, use *Start DLQ redrive* in the SQS console.
- **Events DLQ:** check the message attributes `ERROR_CODE` and `ERROR_MESSAGE`; these events never
  reached the ingestion queue.

- **Processing DLQ:** the job is normally already `FAILED`, with a `failure_code`. That state is
  final, so a redriven message is dropped as a duplicate. To run the claim again, upload it again.

Redriving is safe because processing is idempotent. No alarms are configured yet.

## Pause processing

Disable the schedule `ai-obs-dev-dispatch` in the EventBridge Scheduler console. Uploads are still
ingested and wait as `INGESTED`.

## Teardown

```sh
uv run python -m scripts.teardown
```

This asks for the stack name, then **permanently deletes** the bucket with every object version, the
table, queues and logs. The shared CDK bootstrap stack (`CDKToolkit`) is left in place.

## Layout

```text
app.py, infra/      CDK app, configuration, stack
src/ingestion/      Lambda handler, service, repository
src/dispatcher/     scheduled dispatcher
src/processing/     worker and the ClaimAnalyzer interface
src/shared/         logging, tracing, correlation, schemas, lifecycle, job store
data/claims/        10 synthetic claims (7 valid, 3 invalid)
tests/              unit and infrastructure tests
scripts/            deploy, integration tests, teardown
docs/               design documents
```
