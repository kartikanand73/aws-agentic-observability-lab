"""The agent's three tools: read the claim, analyze it, check the policy rules.

All three are read-only and deterministic. None takes an argument: the request decides which
claim is read, so nothing the model or a claim says can point a tool at another file.
"""

import hashlib
from collections.abc import Callable
from decimal import Decimal
from typing import Any

from pydantic import ValidationError
from strands import tool

from shared.agent_contract import PolicyRule, ToolEvidence
from shared.claim_rules import TOOL_RESULTS, claim_facts, digest, policy_rules, view_for_model
from shared.models import Claim

TOOL_NAMES = tuple(TOOL_RESULTS)

Emit = Callable[..., None]


def no_log(event: str, **fields: Any) -> None:
    pass


class ClaimTools:
    """Tools for one request. Keeps what they returned, so the result never relies on the
    model repeating a figure correctly."""

    def __init__(
        self, load: Callable[[], bytes], review_limit: Decimal, emit: Emit = no_log
    ) -> None:
        self._load = load
        self._emit = emit
        self.review_limit = review_limit
        self.claim: Claim | None = None
        self.rules: list[PolicyRule] | None = None
        self.error: str | None = None
        self.used: list[str] = []
        self.evidence: list[ToolEvidence] = []
        self._claim_sha256 = ""

    def as_list(self) -> list[Any]:
        @tool
        def read_claim() -> dict[str, Any]:
            """Read the claim for this request. Call this first."""
            return self.run("read_claim")

        @tool
        def analyze_claim() -> dict[str, Any]:
            """Work out facts about the claim, such as its largest line and its share of the
            review limit. Call this after read_claim."""
            return self.run("analyze_claim")

        @tool
        def check_policy_rules() -> dict[str, Any]:
            """Check the claim against the policy rules. Call this after read_claim."""
            return self.run("check_policy_rules")

        return [read_claim, analyze_claim, check_policy_rules]

    def run(self, name: str) -> dict[str, Any]:
        actions = {
            "read_claim": self._read,
            "analyze_claim": self._analyze,
            "check_policy_rules": self._check,
        }
        result = actions[name]()
        failed = "error" in result
        if not failed and name not in self.used:
            self.used.append(name)
            # Recorded by this code when the tool runs. The model can't add to it.
            self.evidence.append(
                ToolEvidence(
                    tool=name, claim_sha256=self._claim_sha256, result_sha256=digest(result)
                )
            )
        self._emit("tool_completed", tool=name, succeeded=not failed)
        return result

    def _read(self) -> dict[str, Any]:
        if self.claim is None:
            try:
                body = self._load()
                self.claim = Claim.model_validate_json(body)
                self._claim_sha256 = hashlib.sha256(body).hexdigest()
            except ValidationError:
                self.error = "invalid_claim"
            except Exception as error:
                self.error = "claim_unavailable"
                self._emit("claim_read_failed", error_type=type(error).__name__)
        if self.claim is None:
            return {"error": self.error}
        return view_for_model(self.claim)

    def _analyze(self) -> dict[str, Any]:
        if self.claim is None:
            return {"error": "Call read_claim first"}
        return claim_facts(self.claim, self.review_limit)

    def _check(self) -> dict[str, Any]:
        if self.claim is None:
            return {"error": "Call read_claim first"}
        self.rules = policy_rules(self.claim, self.review_limit)
        return {"rules": [rule.model_dump() for rule in self.rules]}
