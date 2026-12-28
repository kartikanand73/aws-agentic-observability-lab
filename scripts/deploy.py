"""Preview or deploy the stack.

uv run python -m scripts.deploy --diff-only
uv run python -m scripts.deploy
"""

import contextlib

import boto3
from botocore.exceptions import ClientError

from scripts import build_agent
from scripts._common import REGION, cdk, connect, outputs, parser, stack_name
from scripts.tf import terraform_owns


def main() -> None:
    cli = parser("Deploy the stack")
    cli.add_argument("--log-retention-days", type=int, default=14)
    cli.add_argument("--diff-only", action="store_true", help="show changes, deploy nothing")
    cli.add_argument("--bootstrap", action="store_true", help="run cdk bootstrap if it is missing")
    cli.add_argument("--yes", action="store_true", help="skip the IAM change prompt")
    cli.add_argument(
        "--analyzer",
        choices=["deterministic", "agentcore"],
        default="agentcore",
        help="who analyzes claims: plain arithmetic, or the agent",
    )
    cli.add_argument(
        "--fault-injection",
        action="store_true",
        help="allow the deliberate failures in src/shared/faults.py (dev only)",
    )
    cli.add_argument(
        "--otel",
        default="all",
        help="functions that use OpenTelemetry: all, none, or names such as reconciler,ingestion",
    )
    args = cli.parse_args()
    session, account = connect(args)
    if terraform_owns(session, args.env):
        raise SystemExit(f"Terraform manages {args.env!r}. Use another --env, or destroy it first")
    build_agent.main()

    try:
        session.client("ssm").get_parameter(Name="/cdk-bootstrap/hnb659fds/version")
        bootstrapped = True
    except ClientError as error:
        if error.response["Error"]["Code"] != "ParameterNotFound":
            raise
        bootstrapped = False
    print(f"CDK bootstrap present: {bootstrapped}")

    context = [
        "-c", f"env={args.env}",
        "-c", f"log_retention_days={args.log_retention_days}",
        "-c", f"analyzer={args.analyzer}",
        "-c", f"fault_injection={str(args.fault_injection).lower()}",
    ]  # fmt: skip
    if args.otel != "all":
        context += ["-c", f"otel_functions={args.otel}"]
    name = stack_name(args.env)
    if args.diff_only:
        cdk(session, account, "diff", name, "--no-change-set", *context)
        return
    if not bootstrapped:
        if not args.bootstrap:
            raise SystemExit("This account is not bootstrapped for CDK: rerun with --bootstrap")
        cdk(session, account, "bootstrap", f"aws://{account}/{REGION}", *context)
    approval = "never" if args.yes else "broadening"
    cdk(session, account, "deploy", name, "--require-approval", approval, *context)
    values = outputs(session, args.env)
    set_agent_log_retention(session, values["AgentLogGroupName"], args.log_retention_days)
    for key, value in values.items():
        print(f"{key}: {value}")


def set_agent_log_retention(session: boto3.Session, name: str, days: int) -> None:
    """AgentCore creates this log group itself and would keep it forever."""
    logs = session.client("logs")
    with contextlib.suppress(logs.exceptions.ResourceAlreadyExistsException):
        logs.create_log_group(logGroupName=name)
    logs.put_retention_policy(logGroupName=name, retentionInDays=days)


if __name__ == "__main__":
    main()
