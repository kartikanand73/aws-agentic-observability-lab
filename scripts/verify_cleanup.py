"""List what is left of an environment after it was destroyed. Deletes nothing.

uv run python -m scripts.verify_cleanup --env dev

Asks each service directly, by name prefix, so it also finds what a deployment tool forgot.
"""

import sys
from collections.abc import Callable, Iterator
from typing import Any

import boto3

from scripts._common import connect, parser, stack_name

KEPT = """Shared with the rest of the account, so left in place on purpose:
  CDKToolkit stack and its bucket. The bucket also keeps this lab's old code packages
  aws/spans log group and the CloudWatch Transaction Search setting. Spans expire by its retention
  AWS keeps a free backup of each deleted table for 35 days, because point-in-time recovery was on
  The "project" cost allocation tag, if you activated it"""


def leftovers(session: boto3.Session, env: str) -> dict[str, list[str]]:
    prefix = f"ai-obs-{env}"
    runtime = prefix.replace("-", "_")

    def pages(service: str, operation: str, key: str, name: str | None, **kwargs: Any) -> list[str]:
        client: Any = session.client(service)  # type: ignore[call-overload]
        items = [
            i for p in client.get_paginator(operation).paginate(**kwargs) for i in p.get(key, [])
        ]
        return [str(i[name] if name else i) for i in items]

    def starting(names: list[str], *starts: str) -> list[str]:
        """The hyphen matters: `ai-obs-dev` must not match `ai-obs-dev2`."""
        return [n for n in names if n.startswith(starts) or n in {s.rstrip("-_") for s in starts}]

    def stacks() -> list[str]:
        found = session.client("cloudformation").get_paginator("list_stacks").paginate()
        alive = [
            s for p in found for s in p["StackSummaries"] if s["StackStatus"] != "DELETE_COMPLETE"
        ]
        return [s["StackName"] for s in alive if s["StackName"] == stack_name(env)]

    def budgets() -> list[str]:
        account = session.client("sts").get_caller_identity()["Account"]
        found = pages("budgets", "describe_budgets", "Budgets", "BudgetName", AccountId=account)
        return starting(found, f"{prefix}-")

    def queues() -> list[str]:
        urls = pages("sqs", "list_queues", "QueueUrls", None, QueueNamePrefix=prefix)
        return starting([u.split("/")[-1] for u in urls], f"{prefix}-")

    def topics() -> list[str]:
        arns = pages("sns", "list_topics", "Topics", "TopicArn")
        return starting([a.split(":")[-1] for a in arns], f"{prefix}-")

    def alarms() -> list[str]:
        client = session.client("cloudwatch").get_paginator("describe_alarms")
        found = client.paginate(AlarmNamePrefix=f"{prefix}-")
        return [str(a["AlarmName"]) for p in found for a in p["MetricAlarms"]]

    def log_groups() -> list[str]:
        found = pages("logs", "describe_log_groups", "logGroups", "logGroupName")
        return starting(
            found, f"/aws/lambda/{prefix}-", f"/aws/bedrock-agentcore/runtimes/{runtime}_"
        )

    checks: dict[str, Callable[[], list[str]]] = {
        "CloudFormation stacks": stacks,
        "S3 buckets": lambda: starting(
            [str(b["Name"]) for b in session.client("s3").list_buckets()["Buckets"]], f"{prefix}-"
        ),
        "DynamoDB tables": lambda: starting(
            pages("dynamodb", "list_tables", "TableNames", None), f"{prefix}-"
        ),
        "SQS queues": queues,
        "Lambda functions": lambda: starting(
            pages("lambda", "list_functions", "Functions", "FunctionName"), f"{prefix}-"
        ),
        "AgentCore runtimes": lambda: starting(
            pages("bedrock-agentcore-control", "list_agent_runtimes", "agentRuntimes",
                  "agentRuntimeName"),
            f"{runtime}_",
        ),
        "IAM roles": lambda: starting(
            pages("iam", "list_roles", "Roles", "RoleName"), f"{prefix}-"
        ),
        "EventBridge rules": lambda: starting(
            pages("events", "list_rules", "Rules", "Name"), f"{prefix}-"
        ),
        "Schedules": lambda: starting(
            pages("scheduler", "list_schedules", "Schedules", "Name"), f"{prefix}-"
        ),
        "SNS topics": topics,
        "Alarms": alarms,
        "Dashboards": lambda: starting(
            pages("cloudwatch", "list_dashboards", "DashboardEntries", "DashboardName"),
            f"{prefix}-",
        ),
        "Log groups": log_groups,
        "Budgets": budgets,
    }  # fmt: skip
    return {name: check() for name, check in checks.items()}


def lines(found: dict[str, list[str]]) -> Iterator[str]:
    for kind, names in found.items():
        yield f"  {kind:<22} {len(names) if names else 'none'}"
        yield from (f"      {name}" for name in names)


def report(session: boto3.Session, env: str) -> int:
    """Print what is left. Returns 1 if anything is, so scripts can rely on it."""
    found = leftovers(session, env)
    left = sum(len(names) for names in found.values())
    print(f"\nResources named for {env!r}:")
    print("\n".join(lines(found)))
    print(f"\n{'Nothing is left.' if not left else f'{left} resources are left.'}\n{KEPT}")
    return 1 if left else 0


def main() -> None:
    args = parser("Check that an environment is gone").parse_args()
    session, _ = connect(args)
    sys.exit(report(session, args.env))


if __name__ == "__main__":
    main()
