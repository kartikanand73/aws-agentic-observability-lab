"""The worker's own checks on the agent's answer.

`find_problem` is deterministic: it recomputes every fact, rule outcome and tool result from the
claim the worker read, and any difference refuses the answer.

`assess_text` is not a guarantee. It looks for numbers in the model's text that match no known fact.
It can't tell whether a sentence is true, so it flags the text and refuses nothing.
"""

import re
from dataclasses import dataclass
from decimal import Decimal

from shared.agent_contract import ClaimAnalysis
from shared.claim_rules import (
    NEAR_LIMIT_PERCENT,
    TOOL_RESULTS,
    claim_facts,
    percent,
    policy_rules,
    tool_evidence,
)
from shared.models import Claim


def find_problem(
    claim: Claim, claim_sha256: str | None, answer: ClaimAnalysis, review_limit: Decimal
) -> str | None:
    """A static code for the first difference, or None if everything agrees."""
    rules = policy_rules(claim, review_limit)
    failed = [rule.rule for rule in rules if not rule.passed]
    if [(r.rule, r.passed) for r in answer.policy_rules] != [(r.rule, r.passed) for r in rules]:
        return "agent_rule_mismatch"
    if answer.needs_investigation != bool(failed):
        return "agent_flag_mismatch"
    if answer.percent_of_limit != percent(claim.total_charge_amount, review_limit):
        return "agent_percent_mismatch"
    if bool(answer.investigation_items) != bool(failed):
        return "agent_investigation_items_mismatch"

    evidence = {item.tool: item for item in answer.tool_evidence}
    if set(answer.tools_used) != set(TOOL_RESULTS) or set(evidence) != set(TOOL_RESULTS):
        return "agent_tool_evidence_missing"
    for name, item in evidence.items():
        # Older jobs have no stored hash. Their file version is still pinned.
        file_hash = claim_sha256 or item.claim_sha256
        if item != tool_evidence(name, claim, file_hash, review_limit):
            return "agent_tool_evidence_mismatch"
    return None


@dataclass(frozen=True)
class TextAssessment:
    checked: int
    unsupported: int


_NUMBER = re.compile(
    r"(?<![\w.])\$?(\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d+(?:\.\d+)?)(\s?%|\s?percent\b)?"
)


def assess_text(claim: Claim, answer: ClaimAnalysis) -> TextAssessment:
    """Count the numbers in the model's text, and those that match nothing in the claim."""
    text = " ".join([answer.summary, *answer.investigation_items])
    for known in _identifiers(claim):
        text = text.replace(known, " ")
    amounts, percents = _known_numbers(claim, answer.review_limit)
    checked = unsupported = 0
    for number, sign in _NUMBER.findall(text):
        checked += 1
        value = Decimal(number.replace(",", ""))
        if value not in (percents if sign else amounts):
            unsupported += 1
    return TextAssessment(checked, unsupported)


def _identifiers(claim: Claim) -> list[str]:
    """Text that contains digits but is not a quantity. Longest first, so none hides another."""
    names = {claim.claim_id, *(line.procedure_code for line in claim.lines)}
    for day in (claim.service_from, claim.service_to):
        for month in (f"{day:%B}", f"{day:%b}"):
            names |= {f"{month} {day.day}, {day.year}", f"{month} {day.day}"}
        names |= {day.isoformat(), f"{day.month}/{day.day}/{day.year}"}
    return sorted(names, key=len, reverse=True)


def _known_numbers(claim: Claim, review_limit: Decimal) -> tuple[set[Decimal], set[Decimal]]:
    facts = claim_facts(claim, review_limit)
    total = claim.total_charge_amount
    amounts = {total, review_limit, Decimal(facts["line_count"]), Decimal(facts["service_days"])}
    for line in claim.lines:
        amounts |= {line.charge_amount, Decimal(line.line_number), Decimal(line.units)}
    if "dollars_over_review_limit" in facts:
        amounts.add(Decimal(facts["dollars_over_review_limit"]))
    percents = {NEAR_LIMIT_PERCENT, *(percent(x.charge_amount, total) for x in claim.lines)}
    if "percent_of_review_limit_used" in facts:
        percents.add(Decimal(facts["percent_of_review_limit_used"]))
    return amounts, percents
