# Enterprise practices: what is here and what is missing

This is a reference lab with synthetic data, not a production system. This page says which practices it shows, where to
find them, and what a company would still have to add.

## Shown here

| Practice | How | Where |
|---|---|---|
| Every upload handled once | IDs computed from the file version; conditional writes | [decisions](decisions.md) |
| Crashes recover by themselves | Leases with an end time; a scheduled dispatcher | [runbook](runbook.md#what-recovers-by-itself) |
| Retries have limits | Growing random delays, 8 attempts, then `FAILED` | `src/dispatcher/publishing.py` |
| Nothing is lost silently | Dead-letter queues, stuck-job check, lost-upload check | `src/reconciler/` |
| One ID to follow a claim | Correlation ID in every log line, span and job | [tracing](tracing.md) |
| Honest traces | Separate traces with links, not one false trace | [tracing](tracing.md) |
| Audit trail | One record per change, written with the change; no role can edit it | `src/shared/audit.py` |
| The model is not trusted | Code recomputes every fact and refuses a wrong answer | `src/processing/verification.py` |
| Least privilege | One role per function, exact actions, tested | `tests/infra/` |
| No private data in telemetry | No claim content, prompts or answers in logs, traces or history | live tests |
| Alarms lead to action | Every alarm links to its runbook section | [runbook](runbook.md#alarms) |
| Failures are rehearsed | Faults behind a switch, only for test uploads | [evidence](phase-5-evidence.md) |
| Infrastructure is code | Two versions, compared on every push | [comparison](cdk-vs-terraform.md) |
| Supply chain | Locked versions, CI actions pinned by hash, vulnerability and secret scans | `.github/workflows/ci.yml` |

## What can be guaranteed about the agent

| Checked by code: a wrong answer is refused | Only assessed: a person must judge |
|---|---|
| Claim ID, type, totals, line count, limit | Whether the summary reads well |
| Every policy rule and the final flag | Whether the points to investigate are useful |
| That each tool ran on this exact file and returned this exact result | Whether the wording could mislead |
| That points to investigate exist when a rule failed | Numbers in the text: unknown ones raise a metric |

## Missing for production

| Gap | What a company would do |
|---|---|
| Deployed as the account's root user | Use IAM Identity Center and a deployment role. **Fix this first** |
| One account, one region | Separate accounts per environment; decide on a second region |
| AWS-owned encryption keys | Customer-managed KMS keys if policy requires control and audit of key use |
| Public network path to AWS services | VPC endpoints if policy requires private traffic |
| Alarms go to a topic with no subscriber | Connect the on-call tool |
| History expires after 30 days and an administrator could delete it | Export to S3 with Object Lock, keep as long as the rules require |
| No load test | Test at the expected volume before promising any throughput |
| Agent quality not measured over time | A fixed set of claims with expected findings, scored on every model or prompt change |
| Deployment is manual | A pipeline with approval, using short-lived credentials from GitHub |
| No target for availability or speed | Agree on targets, then alarm on them |
| Fictional rules, synthetic claims | Real rules, legal review, and controls for health data. The agent must never decide coverage |
