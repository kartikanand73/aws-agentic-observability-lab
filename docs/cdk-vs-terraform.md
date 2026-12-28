# CDK and Terraform compared

Both create this environment. **Use one of them per environment, never both.** Each would undo the other's changes.
The deploy scripts enforce this: each refuses an environment that belongs to the other.

## Are they really equal?

`scripts.check_parity` compares every setting of every resource: permissions, policies, variables, limits, alarms,
dashboard, budget. It needs no AWS account, and GitHub Actions runs it on every push.

Result on 2026-12-26: 55 resources each, **0 differences, 0 values that couldn't be compared**. Two extras in
Terraform are intended:

| Extra | Reason |
|---|---|
| Bucket for the agent package | CDK uses the account's shared bootstrap bucket |
| The agent's log group | With CDK, the deploy script sets its retention and teardown deletes it |

To test the check itself, one limit was changed and one permission added in a copy. It reported exactly those two.

## How they differ here

| | CDK | Terraform |
|---|---|---|
| Language | Python, the same as the application | HCL |
| Size | 6 files | 6 modules |
| Where state lives | CloudFormation, managed by AWS | A file you must keep, or a backend you set up |
| Failed deployment | Rolls back by itself | Stops; fix and apply again |
| Needs in the account first | CDK bootstrap | Nothing |
| Security rules checked | cdk-nag on every synth | None yet |
| Limits checked before deploying | Leases and timeouts must fit together | Single values only |
| Permissions visible in the preview | Yes | Yes |
| Upload settings | One bucket resource | Eight small resources |

## Which one to choose

- **CDK** if the team writes Python and works only in AWS. Rules such as "a lease must outlast the timeout" are
  ordinary code and tests.
- **Terraform** if the company already runs it, or if the same tool must cover other providers.

For this lab, CDK stays the main version. The dashboard is written once in CDK and exported for Terraform
(`scripts.export_dashboard`), so there is only one to maintain.
