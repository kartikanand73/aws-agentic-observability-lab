"""Assemble the agent package for AgentCore Runtime (Linux arm64) in build/agent.

uv run python -m scripts.build_agent

Works from any computer: it downloads prebuilt Linux packages, so Docker is not needed.
"""

import hashlib
import shutil
import subprocess
import sys

from scripts._common import ROOT

TARGET = ROOT / "build" / "agent"
REQUIREMENTS = ROOT / "agent" / "requirements.txt"
MARKER = ROOT / "build" / "agent-requirements.sha256"
LAUNCHER = """#!/usr/bin/env python3
import sys
from opentelemetry.instrumentation.auto_instrumentation import run
sys.exit(run())
"""


def install() -> None:
    digest = hashlib.sha256(REQUIREMENTS.read_bytes()).hexdigest()
    if TARGET.exists() and MARKER.exists() and MARKER.read_text() == digest:
        return
    uv = shutil.which("uv")
    if not uv:
        sys.exit("uv was not found")
    shutil.rmtree(TARGET, ignore_errors=True)
    subprocess.run(
        [uv, "pip", "install", "--quiet", "--target", str(TARGET), "--no-compile",
         "--python-version", "3.12", "--python-platform", "aarch64-manylinux_2_28",
         "--only-binary", ":all:", "-r", str(REQUIREMENTS)],
        check=True,
    )  # fmt: skip
    # Replace launchers written for this computer with the one Linux launcher that is needed.
    shutil.rmtree(TARGET / "bin", ignore_errors=True)
    shutil.rmtree(TARGET / "Scripts", ignore_errors=True)
    (TARGET / "bin").mkdir()
    (TARGET / "bin" / "opentelemetry-instrument").write_bytes(LAUNCHER.encode())
    MARKER.write_text(digest)


def copy_code() -> None:
    skip = shutil.ignore_patterns("__pycache__", "*.pyc")
    for source in (ROOT / "agent" / "claims_agent", ROOT / "src" / "shared"):
        destination = TARGET / source.name
        shutil.rmtree(destination, ignore_errors=True)
        shutil.copytree(source, destination, ignore=skip)
    for name in ("main.py", "serve.py"):
        shutil.copy(ROOT / "agent" / name, TARGET / name)


def main() -> None:
    install()
    copy_code()
    size = sum(f.stat().st_size for f in TARGET.rglob("*") if f.is_file()) / 1_048_576
    print(f"Agent package ready: {TARGET} ({size:.0f} MB)")


if __name__ == "__main__":
    main()
