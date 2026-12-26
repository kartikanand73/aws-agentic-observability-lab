"""Claim analysis behind an interface.

The worker depends only on `ClaimAnalyzer`. `DeterministicAnalyzer` does the arithmetic here;
`AgentCoreAnalyzer` (agentcore.py) asks the agent. Leases, retries and persistence are the same.
"""

from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Protocol

from shared.agent_contract import ClaimAnalysis
from shared.job_store import Job
from shared.models import Claim, ClaimType


@dataclass(frozen=True)
class AnalysisResult:
    analyzer: str
    analyzer_version: str
    claim_type: str
    category: str
    line_count: int
    total_charge_amount: Decimal
    currency: str
    review_threshold: Decimal
    exceeds_threshold: bool
    agent: ClaimAnalysis | None = None
    agent_trace_id: str | None = None
    agent_invocation_ms: int | None = None
    # What the worker checked itself, and what it can only assess. See processing/verification.py.
    verification: dict[str, Any] | None = None

    def as_item(self) -> dict[str, Any]:
        item = {k: v for k, v in vars(self).items() if k != "agent" and v is not None}
        if self.agent:
            item["agent"] = self.agent.model_dump(
                include={
                    "summary",
                    "needs_investigation",
                    "investigation_items",
                    "policy_rules",
                    "percent_of_limit",
                    "tools_used",
                    "model_id",
                    "input_tokens",
                    "output_tokens",
                    "notice",
                    "cost",
                }
            )
        return item


class ClaimAnalyzer(Protocol):
    def analyze(self, claim: Claim, job: Job) -> AnalysisResult:
        """Must be safe to repeat: a retry can analyze the same claim again."""
        ...


_CATEGORIES = {
    ClaimType.PROFESSIONAL: "medical",
    ClaimType.INSTITUTIONAL: "medical",
    ClaimType.DENTAL: "dental",
    ClaimType.PHARMACY: "pharmacy",
}


class DeterministicAnalyzer:
    """Fictional rules for synthetic data; not a real adjudication."""

    def __init__(self, review_threshold: Decimal) -> None:
        self._threshold = review_threshold

    def analyze(self, claim: Claim, job: Job) -> AnalysisResult:
        total = sum((line.charge_amount for line in claim.lines), Decimal("0"))
        return AnalysisResult(
            analyzer="deterministic",
            analyzer_version="1.0",
            claim_type=claim.claim_type.value,
            category=_CATEGORIES[claim.claim_type],
            line_count=len(claim.lines),
            total_charge_amount=total,
            currency=claim.currency,
            review_threshold=self._threshold,
            exceeds_threshold=total > self._threshold,
        )
