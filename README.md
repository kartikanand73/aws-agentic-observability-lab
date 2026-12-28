# aws-agentic-observability-lab

A small, event-driven claims pipeline in which every claim can be followed by one correlation ID
through its functions, their logs and traces, and the database. All claims are synthetic.

- **Phase 1:** upload, validate and record each claim once.
- **Phase 2:** every five minutes, dispatch waiting jobs to a worker that analyzes each claim and
  commits exactly one result, recovering from crashes along the way.

- **Phase 3:** a Strands agent in Amazon Bedrock AgentCore Runtime reads each claim, checks fictional
  policy rules with tools, and writes a summary with points to investigate.
- **Phase 4:** metrics, a dashboard, alarms, a check for stuck jobs, model cost per claim, and ten failures
  demonstrated in AWS.
- **Phase 5:** OpenTelemetry with links between traces, limited retries with growing delays, a history of every
  job change, detection of lost uploads, independent checks on the agent's answer, a Terraform version, and CI

```mermaid
flowchart LR
  S3[(S3)] --> EB[EventBridge] --> Q1[SQS] --> L1[Ingestion] --> DB[(DynamoDB)]
  SCH[Scheduler<br/>5 min] --> L2[Dispatcher] --> Q2[SQS] --> L3[Worker] --> DB
  DB --> L2
  L3 <--> AG[AgentCore agent<br/>3 tools + model]
  DB --> R[Reconciler<br/>5 min]
  L1 & L2 & L3 & AG & R -.-> CW[CloudWatch<br/>dashboard + alarms] --> SNS[SNS]
```

- [Architecture, lifecycle, failure handling and permissions](docs/architecture.md)
- [Decisions](docs/decisions.md)
- [Tracing and correlation](docs/tracing.md)
- [Logs Insights queries](docs/logs-insights.md)
- [Phase 2 test evidence, limits and practices](docs/phase-2-evidence.md)
- [Phase 3 test evidence and limits](docs/phase-3-evidence.md)
- [Runbook: investigate, recover and replay](docs/runbook.md)
- [Metrics and cost](docs/metrics.md)
- [Phase 4 evidence: ten live failures](docs/phase-4-evidence.md)
- [Phase 5 evidence](docs/phase-5-evidence.md)
- [Deploy with Terraform](docs/terraform-deployment.md) and [how it compares with CDK](docs/cdk-vs-terraform.md)
- [Tear down and bring back](docs/teardown.md)
- [Enterprise practices and what is missing](docs/enterprise-best-practices.md)

The agent does not make coverage decisions.

## Prerequisites

- [uv](https://docs.astral.sh/uv/) (installs Python 3.12 if needed) and Node.js 20 or newer
- AWS credentials, for example from `aws login`
- Access to Amazon Nova 2 Lite in Amazon Bedrock
- Docker is not needed

Commands below work in PowerShell, cmd and bash.

To deploy with Terraform instead, see [terraform-deployment.md](docs/terraform-deployment.md).

## Test locally

```sh
uv sync
uv run pytest
uv run ruff check .
uv run mypy src infra scripts agent app.py
```

Tests use fake credentials and in-memory AWS services. GitHub Actions runs the same checks on every push, plus CDK
synth, the CDK-Terraform comparison, a secret scan and a vulnerability scan. It has no AWS access and deploys nothing.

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
| `--analyzer` | `agentcore` | `deterministic` turns the agent off |
| `--fault-injection` | off | Allows the deliberate failures below; `dev` only |
| `--otel` | `all` | Functions on OpenTelemetry; `none` goes back to the X-Ray SDK |
| `--profile` | none | AWS profile |

Alarms are switched off for now with `alarms_enabled` in `cdk.json`. Set it to `true` and deploy to bring back all 23.
They notify nobody until you [subscribe an email address](docs/runbook.md#get-notified-by-email).

The review threshold is `claim_review_threshold` in `cdk.json` (default `5000.00`).

Security checks (cdk-nag) run on every synth. A new finding stops the deployment.

## Try the agent on your computer

```sh
uv run python -m scripts.run_agent data/claims/03-institutional-inpatient.json
```

This runs the same agent code against a local file with the real Bedrock model. It creates nothing in
AWS and costs a fraction of a cent.

## Integration tests

```sh
uv run python -m scripts.integration_test
uv run python -m scripts.integration_test_phase2
uv run python -m scripts.integration_test_phase3
```

The first covers ingestion. The third covers the agent and takes up to 10 minutes. The second covers
dispatch and recovery: run it with `--analyzer deterministic` deployed, where it takes about 15
minutes, because the agent's longer timeouts stretch its retry test to about an hour. It
also writes four synthetic jobs to the table to stage a crash, a race and a permanent failure.

The first uploads the 10 claims, replays events, checks access controls and waits about 8 minutes for a
malformed message to reach the DLQ. Add `--skip-dlq` to skip that wait.

## Failure experiments

```sh
uv run python -m scripts.deploy --fault-injection
uv run python -m scripts.failure_experiments --evidence failures.json
uv run python -m scripts.deploy
```

Causes thirteen failures in the real environment and checks detection, alarms and recovery. It takes about 90
minutes, makes about 18 agent calls and pauses the dispatcher for part of that time. **The last command turns the
failures off again.**

`scripts.alarm_tests` sets off four more alarms in about 30 minutes, without agent calls.

## Cost report

```sh
uv run python -m scripts.cost_report --hours 24 --check-prices
```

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

Redriving is safe because processing is idempotent. All three dead-letter queues have an alarm.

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
src/reconciler/     read-only check for stuck jobs
agent/              the Strands agent, its tools and its AgentCore entry point
src/shared/         logging, tracing, metrics, cost, correlation, schemas, lifecycle, job store
data/claims/        10 synthetic claims (7 valid, 3 invalid)
tests/              unit and infrastructure tests
scripts/            deploy, live tests, failure experiments, replay, cost report, teardown
docs/               design, runbook and evidence
```
