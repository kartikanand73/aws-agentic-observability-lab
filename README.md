# aws-agentic-observability-lab

Phase 1: a small, event-driven claim ingestion pipeline in which every claim can be followed by one
correlation ID through logs, traces and the database. All claims are synthetic.

```mermaid
flowchart LR
  S3[(S3)] -->|Object Created| EB[EventBridge] --> Q[SQS] --> L[Lambda] --> DB[(DynamoDB)]
  Q -.-> D[Ingestion DLQ]
  EB -.-> E[Events DLQ]
```

- [Architecture, outcomes and permissions](docs/architecture.md)
- [Decisions](docs/decisions.md)
- [Tracing limits](docs/tracing.md)
- [Logs Insights queries](docs/logs-insights.md)

AgentCore, scheduled processing and later phases are not implemented.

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

Security checks (cdk-nag) run on every synth. A new finding stops the deployment.

## Integration test

```sh
uv run python -m scripts.integration_test
```

This uploads the 10 claims, replays events, checks access controls and waits about 8 minutes for a
malformed message to reach the DLQ. Add `--skip-dlq` to skip that wait.

## Try one claim

```sh
aws s3 cp data/claims/01-professional-office-visit.json s3://<BucketName>/claims/incoming/
aws dynamodb scan --table-name ai-obs-dev-jobs --region us-east-1
```

Take `correlation_id` from the result and use it in the
[follow one claim](docs/logs-insights.md) query.

## Dead-lettered messages

Find the cause first by searching the logs for the message's `sqs_message_id`. Then:

- **Ingestion DLQ:** after fixing the cause, use *Start DLQ redrive* in the SQS console.
- **Events DLQ:** check the message attributes `ERROR_CODE` and `ERROR_MESSAGE`; these events never
  reached the ingestion queue.

Redriving is safe because processing is idempotent. No alarms are configured in Phase 1.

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
src/shared/         logging, tracing, correlation, schemas
data/claims/        10 synthetic claims (7 valid, 3 invalid)
tests/              unit and infrastructure tests
scripts/            deploy, integration test, teardown
docs/               design documents
```
