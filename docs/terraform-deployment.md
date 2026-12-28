# Deploy with Terraform

This creates the same environment as CDK, from the same `src/` code and the same agent package. The default name is
`tf`, so its resources are called `ai-obs-tf-...`.

**Status:** validated, planned against a real account (82 to add), and compared with CDK setting by setting. Not yet
applied in AWS.

## Before you start

| Needed | Why |
|---|---|
| Terraform 1.10 or newer, Python 3.12 with `uv` | Run the scripts |
| An AWS sign-in in `us-east-1` with permission to create the resources | Deploy |
| Access to Amazon Nova 2 Lite in Bedrock | The agent's model |
| CloudWatch Transaction Search on | Traces in `aws/spans` |

CDK bootstrap is not needed.

## Deploy

```sh
uv sync
uv run python -m scripts.tf plan
uv run python -m scripts.tf deploy     # shows the plan, then asks
```

The wrapper builds the agent package, passes your current sign-in to Terraform, and refuses an environment that CDK
manages. Plain Terraform works too, after `uv run python -m scripts.build_agent`:

```sh
cd terraform
cp terraform.tfvars.example terraform.tfvars
terraform init
terraform plan -out deploy.tfplan
terraform apply deploy.tfplan
```

Then test it. Every script accepts `--env`:

```sh
uv run python -m scripts.integration_test --env tf --skip-dlq
uv run python -m scripts.integration_test_phase3 --env tf
```

These two make 14 agent calls.

## State

State records what Terraform manages. It is a local file, `terraform/terraform.tfstate`, and Git ignores it. **Keep
it until you have destroyed the environment**; without it, Terraform no longer knows what to delete.

For more than one person, copy `backend.tf.example` to `backend.tf`. That keeps state in an S3 bucket with a lock,
so two people can't change the environment at once.

## Layout

| Module | Holds |
|---|---|
| `security` | Every role and permission |
| `ingestion` | Claims bucket, queues, upload rule, both tables, ingestion function |
| `processing` | Processing queues, dispatcher, worker, schedule |
| `agentcore` | Package bucket, agent runtime, its log group |
| `observability` | Reconciler, alarms, dashboard, alert topic, budget |
| `lambda_function` | How every function is configured, used by the others |

## Destroy

```sh
uv run python -m scripts.tf destroy
```

See [teardown.md](teardown.md).
