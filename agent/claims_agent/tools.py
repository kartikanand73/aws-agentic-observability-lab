"""The agent's three tools: read the claim, analyze it, check the policy rules.

All three are read-only and deterministic. None takes an argument: the request decides which
claim is read, so nothing the model or a claim says can point a tool at another file.
"""

from collections.abc import Callable
from decimal import ROUND_HALF_UP, Decimal
from typing import Any

from pydantic import ValidationError
from strands import tool

from shared.agent_contract import PolicyRule
from shared.models import Claim, ClaimType

NEAR_LIMIT_PERCENT = Decimal("90")
MEDICAL = (ClaimType.PROFESSIONAL, ClaimType.INSTITUTIONAL)
TOOL_NAMES = ("read_claim", "analyze_claim", "check_policy_rules")

Emit = Callable[..., None]


def no_log(event: str, **fields: Any) -> None:
    pass


def view_for_model(claim: Claim) -> dict[str, Any]:
    """The only view of a claim the model gets. No member, payer, provider or diagnosis."""
    return {
        "claim_id": claim.claim_id,
        "claim_type": claim.claim_type.value,
        "service_from": claim.service_from.isoformat(),
        "service_to": claim.service_to.isoformat(),
        "total_charge_amount": str(claim.total_charge_amount),
        "currency": claim.currency,
        "has_diagnosis_code": bool(claim.diagnosis_codes),
        "lines": [
            {
                "line_number": line.line_number,
                "procedure_code": line.procedure_code,
                "units": line.units,
                "charge_amount": str(line.charge_amount),
            }
            for line in claim.lines
        ],
    }


def percent(part: Decimal, whole: Decimal) -> Decimal:
    if whole == 0:
        return Decimal("0")
    return (part * 100 / whole).quantize(Decimal("0.1"), rounding=ROUND_HALF_UP)


def claim_facts(claim: Claim, review_limit: Decimal) -> dict[str, Any]:
    largest = max(claim.lines, key=lambda line: line.charge_amount)
    total = claim.total_charge_amount
    # Over the limit, give the excess in dollars. Given "421.3 percent of the limit", the model
    # wrote "exceeds the limit by a factor of 421.3".
    against_limit = (
        {"dollars_over_review_limit": str(total - review_limit)}
        if total > review_limit
        else {"percent_of_review_limit_used": str(percent(total, review_limit))}
    )
    return {
        "line_count": len(claim.lines),
        "service_days": (claim.service_to - claim.service_from).days + 1,
        "largest_line_number": largest.line_number,
        "largest_line_percent_of_total": str(
            percent(largest.charge_amount, claim.total_charge_amount)
        ),
        "review_limit": str(review_limit),
        **against_limit,
    }


def policy_rules(claim: Claim, review_limit: Decimal) -> list[PolicyRule]:
    """Fictional rules for synthetic data."""
    total = claim.total_charge_amount
    within = total <= review_limit
    # Compare exact amounts: percent() is rounded for display.
    near = total * 100 >= review_limit * NEAR_LIMIT_PERCENT
    return [
        PolicyRule(
            rule="amount_is_positive",
            passed=total > 0,
            detail="The total charge must be more than zero",
        ),
        PolicyRule(
            rule="amount_within_review_limit",
            passed=within,
            detail="The total charge must not exceed the review limit",
        ),
        PolicyRule(
            rule="amount_not_close_to_limit",
            passed=not (within and near),
            detail=f"Totals at {NEAR_LIMIT_PERCENT}% or more of the limit get a second look",
        ),
        PolicyRule(
            rule="medical_claim_has_diagnosis",
            passed=claim.claim_type not in MEDICAL or bool(claim.diagnosis_codes),
            detail="Professional and institutional claims need a diagnosis code",
        ),
    ]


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
        self._emit("tool_completed", tool=name, succeeded=not failed)
        return result

    def _read(self) -> dict[str, Any]:
        if self.claim is None:
            try:
                self.claim = Claim.model_validate_json(self._load())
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
