"""Preview or deploy the stack.

uv run python -m scripts.deploy --diff-only
uv run python -m scripts.deploy
"""

from botocore.exceptions import ClientError

from scripts._common import REGION, cdk, connect, outputs, parser, stack_name


def main() -> None:
    cli = parser("Deploy the Phase 1 stack")
    cli.add_argument("--log-retention-days", type=int, default=14)
    cli.add_argument("--diff-only", action="store_true", help="show changes, deploy nothing")
    cli.add_argument("--bootstrap", action="store_true", help="run cdk bootstrap if it is missing")
    cli.add_argument("--yes", action="store_true", help="skip the IAM change prompt")
    args = cli.parse_args()
    session, account = connect(args)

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
    ]  # fmt: skip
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
    for key, value in outputs(session, args.env).items():
        print(f"{key}: {value}")


if __name__ == "__main__":
    main()
