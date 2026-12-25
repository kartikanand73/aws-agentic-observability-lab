"""Delete the stack and ALL of its data, including every object version.

uv run python -m scripts.teardown
"""

import contextlib
import sys

from scripts import build_agent
from scripts._common import cdk, connect, outputs, parser, stack_name


def main() -> None:
    cli = parser("Delete the Phase 1 stack and its data")
    cli.add_argument("--confirm", help="stack name, for non-interactive use")
    args = cli.parse_args()
    session, account = connect(args)
    name = stack_name(args.env)
    values = outputs(session, args.env)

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
    print("Done. CDK bootstrap resources (CDKToolkit) are shared and were left in place.")


if __name__ == "__main__":
    main()
