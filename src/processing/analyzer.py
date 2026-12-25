"""Claim analysis behind an interface.

The worker depends only on `ClaimAnalyzer`. Phase 3 can add an AgentCore adapter that
implements it, without touching leases, retries, tracing or persistence.
"""

from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Protocol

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

    def as_item(self) -> dict[str, Any]:
        return dict(vars(self))


class ClaimAnalyzer(Protocol):
    def analyze(self, claim: Claim) -> AnalysisResult:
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

    def analyze(self, claim: Claim) -> AnalysisResult:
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
