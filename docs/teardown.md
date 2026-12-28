# Tear down

**This deletes all data, permanently.** GitHub keeps the code, the evidence and the documents. The AWS environment is
meant to be disposable.

## 1. Export the evidence

```sh
uv run python -m scripts.export_evidence --since 2026-12-25T00:00
```

This writes jobs, history, alarm changes, logs, spans and pictures of the dashboard graphs to `evidence/dev/`. Account
and access key IDs are replaced. Git ignores the folder; copy what you want to keep into `docs/`.

Logs in AWS expire after 14 days anyway.

## 2. Destroy

| Created with | Command |
|---|---|
| CDK | `uv run python -m scripts.teardown --env dev` |
| Terraform | `uv run python -m scripts.tf destroy` |

Each asks you to type the environment's name. The CDK command also stops if no evidence was exported. Both empty the
versioned bucket, including old versions and delete markers.

## 3. Check

Both commands end with this check. To run it alone:

```sh
uv run python -m scripts.verify_cleanup --env dev
```

It asks 14 services for anything that carries the environment's name, and deletes nothing. The answer should be
"Nothing is left". Usage from before the teardown can still appear on the bill for a day or two.

## What stays, on purpose

| Resource | Why | Cost |
|---|---|---|
| `CDKToolkit` stack and its bucket | Shared by every CDK project in the account | Storage of old packages, a few cents a month |
| `aws/spans` log group and Transaction Search | Account-wide setting | Storage until the spans expire |
| Backups of the two tables | AWS keeps them for 35 days, because point-in-time recovery was on | Free |

To remove this lab's old packages from the shared bucket, use `cdk gc`, which deletes only packages that no stack uses.
Read what it lists first: it covers every CDK project in the account.

## Bring it back

```sh
git clone https://github.com/kartikanand73/aws-agentic-observability-lab.git
cd aws-agentic-observability-lab
uv sync
uv run python -m scripts.deploy        # CDK
uv run python -m scripts.tf deploy     # or Terraform
```

Prerequisites are in the [README](../README.md) and in [terraform-deployment.md](terraform-deployment.md). Three things
are not restored, because they are outside the code: your email subscription to the alert topic, the data, and the
activation of the `project` cost allocation tag.
