"""Shared helpers for the operational scripts."""

import argparse
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

import boto3
from botocore.exceptions import ClientError

ROOT = Path(__file__).resolve().parent.parent
TERRAFORM = ROOT / "terraform"
REGION = "us-east-1"
CDK_CLI = "aws-cdk@2.1152.0"


def parser(description: str, env: str = "dev") -> argparse.ArgumentParser:
    result = argparse.ArgumentParser(description=description)
    result.add_argument("--env", default=env)
    result.add_argument("--profile", help="AWS profile (default: the usual credential chain)")
    result.add_argument("--expected-account", help="stop unless this is the active account")
    return result


def connect(args: argparse.Namespace) -> tuple[boto3.Session, str]:
    session = boto3.Session(profile_name=args.profile, region_name=REGION)
    identity = session.client("sts").get_caller_identity()
    account = identity["Account"]
    print(f"Account {account}, region {REGION}, identity {identity['Arn']}")
    if args.expected_account and account != args.expected_account:
        sys.exit(f"Refusing to continue: expected account {args.expected_account}")
    return session, account


def stack_name(env: str) -> str:
    return f"ai-obs-{env}-ingestion"


def outputs(session: boto3.Session, env: str) -> dict[str, str]:
    """Names and addresses of a deployed environment, whichever tool created it."""
    found = cdk_outputs(session, env)
    if found is not None:
        return found
    state = terraform_outputs()
    if state.get("TableName") == f"ai-obs-{env}-jobs":
        return state
    sys.exit(f"No deployed environment named {env!r} was found")


def cdk_outputs(session: boto3.Session, env: str) -> dict[str, str] | None:
    try:
        stacks = session.client("cloudformation").describe_stacks(StackName=stack_name(env))
    except ClientError as error:
        if "does not exist" in str(error):
            return None
        raise
    return {o["OutputKey"]: o["OutputValue"] for o in stacks["Stacks"][0].get("Outputs", [])}


def terraform_outputs() -> dict[str, str]:
    terraform = shutil.which("terraform")
    if not terraform or not (TERRAFORM / ".terraform").exists():
        return {}
    result = subprocess.run(
        [terraform, f"-chdir={TERRAFORM}", "output", "-json"],
        capture_output=True, text=True, check=False,
    )  # fmt: skip
    values = json.loads(result.stdout) if result.returncode == 0 and result.stdout else {}
    return {k: str(v["value"]) for k, v in values.items()}


def credentials_environment(session: boto3.Session) -> dict[str, str]:
    """This session's credentials for a child process only. Nothing is printed or saved.

    CDK and Terraform can't use every login type that boto3 supports, such as `aws login`.
    """
    credentials: Any = session.get_credentials()
    frozen = credentials.get_frozen_credentials()
    child = {k: v for k, v in os.environ.items() if k not in ("AWS_PROFILE", "AWS_SESSION_TOKEN")}
    child |= {
        "AWS_ACCESS_KEY_ID": frozen.access_key,
        "AWS_SECRET_ACCESS_KEY": frozen.secret_key,
        "AWS_REGION": REGION,
        "AWS_DEFAULT_REGION": REGION,
    }
    if frozen.token:
        child["AWS_SESSION_TOKEN"] = frozen.token
    return child


def cdk(session: boto3.Session, account: str, *arguments: str) -> None:
    """Run the pinned CDK CLI with this session's credentials.

    Credentials go through the child process environment only, so every login type that
    boto3 supports works, and nothing is printed or written to disk.
    """
    npx = shutil.which("npx")
    if not npx:
        sys.exit("npx was not found: install Node.js 20 or newer")
    child = credentials_environment(session)
    child |= {"CDK_DEFAULT_ACCOUNT": account, "CDK_DEFAULT_REGION": REGION}
    command = [npx, "--yes", CDK_CLI, *arguments]
    subprocess.run(command, cwd=ROOT, env=child, check=True)
