"""Plan, deploy or destroy the Terraform version.

uv run python -m scripts.tf plan
uv run python -m scripts.tf deploy
uv run python -m scripts.tf destroy

Never manages an environment that CDK created. The default name is `tf`.
"""

import shutil
import subprocess
import sys

import boto3

from scripts import build_agent
from scripts._common import (
    TERRAFORM,
    cdk_outputs,
    connect,
    credentials_environment,
    parser,
    terraform_outputs,
)
from scripts.verify_cleanup import report


def terraform_owns(session: boto3.Session, env: str) -> bool:
    """True if the environment's jobs table exists and Terraform created it."""
    client = session.client("dynamodb")
    try:
        arn = client.describe_table(TableName=f"ai-obs-{env}-jobs")["Table"]["TableArn"]
    except client.exceptions.ResourceNotFoundException:
        return False
    tags = client.list_tags_of_resource(ResourceArn=arn).get("Tags", [])
    return {"Key": "managed-by", "Value": "terraform"} in tags


def main() -> None:
    cli = parser("Terraform deployment", env="tf")
    cli.add_argument("action", choices=["plan", "deploy", "destroy"])
    cli.add_argument("--yes", action="store_true", help="deploy without asking")
    cli.add_argument("--confirm", help="environment prefix, to destroy without a prompt")
    cli.add_argument("--analyzer", choices=["deterministic", "agentcore"], default="agentcore")
    args = cli.parse_args()
    session, _ = connect(args)
    terraform = shutil.which("terraform")
    if not terraform:
        sys.exit("terraform was not found: install version 1.10 or newer")
    if cdk_outputs(session, args.env) is not None:
        sys.exit(f"CDK manages {args.env!r}. Use another --env, or destroy that stack first")
    current = terraform_outputs().get("TableName")
    if current and current != f"ai-obs-{args.env}-jobs":
        sys.exit(f"The Terraform state belongs to {current}. Changing --env would replace it all")

    environment = credentials_environment(session)

    def run(*arguments: str) -> None:
        command = [terraform, f"-chdir={TERRAFORM}", *arguments]
        if subprocess.run(command, env=environment, check=False).returncode:
            sys.exit(f"terraform {arguments[0]} failed")

    build_agent.main()
    run("init", "-input=false")
    variables = ["-var", f"environment={args.env}", "-var", f"analyzer={args.analyzer}"]
    prefix = f"ai-obs-{args.env}"
    if args.action == "plan":
        run("plan", "-input=false", *variables)
    elif args.action == "deploy":
        saved = "../build/deploy.tfplan"
        run("plan", "-input=false", f"-out={saved}", *variables)
        if not args.yes and input("Deploy exactly this plan? Type yes: ") != "yes":
            sys.exit("Cancelled: nothing was changed")
        run("apply", "-input=false", saved)
    else:
        print(f"This permanently deletes every {prefix} resource and all of its data.")
        if (args.confirm or input(f"Type {prefix} to continue: ")) != prefix:
            sys.exit("Cancelled: nothing was deleted")
        run("destroy", "-input=false", "-auto-approve", *variables)
        sys.exit(report(session, args.env))


if __name__ == "__main__":
    main()
