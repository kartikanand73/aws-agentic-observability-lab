"""Deliberate failures for experiments. Off by default, and allowed only in `dev`.

A fault happens only if both are true:
1. the stack was deployed with fault injection on, and
2. the claim was uploaded under claims/incoming/fault/<name>/.

So an ordinary claim can't be affected, even while experiments run.
"""

import os
import re

PREFIX = "claims/incoming/fault/"

PUBLISH_FAILURE = "publish-failure"  # the first send goes to a queue that doesn't exist
PUBLISH_OUTAGE = "publish-outage"  # the same, on every attempt
PUBLISH_REJECTED = "publish-rejected"  # the message is empty, which SQS never accepts
WORKER_TIMEOUT = "worker-timeout"  # the worker hangs until Lambda stops it
WORKER_CRASH = "worker-crash"  # the worker process dies while it holds the lease
AGENT_FAILURE = "agent-failure"  # the first call goes to an agent endpoint that doesn't exist
AGENT_OUTAGE = "agent-outage"  # the same, on every attempt
TOOL_FAILURE = "tool-failure"  # read_claim asks S3 for a version that doesn't exist
INVALID_RESPONSE = "invalid-response"  # the agent reports a wrong total

EVERY_ATTEMPT = frozenset({AGENT_OUTAGE, PUBLISH_OUTAGE})


def active(name: str, source_key: str, attempt: int) -> bool:
    """Faults hit the first attempt only, so recovery can be observed, unless listed above."""
    if os.getenv("FAULT_INJECTION") != "enabled":
        return False
    found = re.match(re.escape(PREFIX) + r"([a-z-]+)/", source_key)
    return bool(found) and found[1] == name and (attempt == 1 or name in EVERY_ATTEMPT)  # type: ignore[index]
