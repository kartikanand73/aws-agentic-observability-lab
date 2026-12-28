"""Delete the CDK environment and ALL of its data, including every object version.

uv run python -m scripts.teardown --env dev

Export evidence first: uv run python -m scripts.export_evidence. For the Terraform version, use
`scripts.tf destroy`. Shared account resources are never touched.
"""

import contextlib
import sys

from scripts import build_agent
from scripts._common import ROOT, cdk, cdk_outputs, connect, parser, stack_name
from scripts.verify_cleanup import report


def main() -> None:
    cli = parser("Delete the CDK stack and its data")
    cli.add_argument("--confirm", help="stack name, for non-interactive use")
    cli.add_argument("--no-evidence", action="store_true", help="go on without exported evidence")
    args = cli.parse_args()
    session, account = connect(args)
    name = stack_name(args.env)
    values = cdk_outputs(session, args.env)
    if values is None:
        sys.exit(f"There is no CDK stack named {name}")
    if not args.no_evidence and not (ROOT / "evidence" / args.env / "jobs.json").exists():
        sys.exit("No exported evidence. Run scripts.export_evidence first, or add --no-evidence")

    print("This permanently deletes:")
    for key, value in values.items():
        print(f"  {key}: {value}")
    if (args.confirm or input(f"Type {name} to continue: ")) != name:
        sys.exit("Cancelled: nothing was deleted")

    # Stop new events first so nothing arrives while the bucket is being emptied.
    session.client("events").disable_rule(Name=values["RuleName"])
    failed = session.resource("s3").Bucket(values["BucketName"]).object_versions.delete()
    if any(page.get("Errors") for page in failed):
        sys.exit("Some objects could not be deleted: the stack was left in place")
    build_agent.main()  # CDK needs the package present even to delete the stack
    cdk(session, account, "destroy", name, "--force", "-c", f"env={args.env}")
    logs = session.client("logs")
    with contextlib.suppress(logs.exceptions.ResourceNotFoundException):
        logs.delete_log_group(logGroupName=values["AgentLogGroupName"])
    sys.exit(report(session, args.env))


if __name__ == "__main__":
    main()
