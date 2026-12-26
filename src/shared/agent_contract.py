"""What the worker sends the agent and what the agent sends back. Both sides import this."""

from decimal import Decimal
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field

from shared.model_cost import ModelCost


class AgentRequest(BaseModel):
    """Identity and location only, never claim content."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    job_id: str = Field(min_length=1)
    correlation_id: str = Field(min_length=1)
    source_bucket: str = Field(min_length=3)
    source_key: str = Field(pattern=r"^claims/incoming/.+\.json$")
    source_version_id: str = Field(min_length=1)
    attempt: int = Field(default=1, ge=1)


class PolicyRule(BaseModel):
    rule: str
    passed: bool
    detail: str


class ToolEvidence(BaseModel):
    """Written by the tool code when a tool runs. The worker recomputes both hashes."""

    tool: str
    claim_sha256: str
    result_sha256: str


class ModelFindings(BaseModel):
    """The part of the result the model writes. Figures and rule outcomes are not in here."""

    summary: str = Field(
        min_length=1,
        max_length=600,
        description="Two or three plain sentences describing the claim",
    )
    investigation_items: list[Annotated[str, Field(min_length=1, max_length=200)]] = Field(
        max_length=8, description="Specific facts a person should check; empty if there are none"
    )


class ClaimAnalysis(BaseModel):
    """The structured result. Only `summary` and `investigation_items` come from the model."""

    claim_id: str
    claim_type: str
    line_count: int
    total_charge_amount: Decimal
    review_limit: Decimal
    percent_of_limit: Decimal
    summary: str
    policy_rules: list[PolicyRule]
    needs_investigation: bool
    investigation_items: list[str]
    tools_used: list[str]
    tool_evidence: list[ToolEvidence] = []
    model_id: str
    input_tokens: int
    output_tokens: int
    cost: ModelCost | None = None
    notice: str = "Synthetic data. This is not an insurance coverage decision."


class AgentReply(BaseModel):
    status: Literal["ok", "error"]
    error_code: str | None = None
    analysis: ClaimAnalysis | None = None
    trace_id: str | None = None
