"""Input schemas: the S3 event envelope and the claim document."""

from datetime import date
from decimal import Decimal
from enum import StrEnum
from typing import Annotated, Literal, Self

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, ValidationError, model_validator

MAX_REPORTED_ERRORS = 20


# --- Event envelope: tolerant of extra fields, because AWS may add some ---


class _Bucket(BaseModel):
    name: str = Field(min_length=3)


class _Object(BaseModel):
    key: str = Field(min_length=1)
    size: int = Field(ge=0)
    version_id: str = Field(alias="version-id", min_length=1)
    etag: str | None = None


class _Detail(BaseModel):
    bucket: _Bucket
    object: _Object


class S3ObjectCreatedEvent(BaseModel):
    id: str = Field(min_length=1)
    source: Literal["aws.s3"]
    detail_type: Literal["Object Created"] = Field(alias="detail-type")
    time: AwareDatetime
    detail: _Detail


# --- Claim document: strict, unknown fields are rejected ---


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)


class ClaimType(StrEnum):
    PROFESSIONAL = "professional"
    INSTITUTIONAL = "institutional"
    DENTAL = "dental"
    PHARMACY = "pharmacy"


Money = Annotated[Decimal, Field(ge=0, max_digits=12, decimal_places=2)]


class Provider(_Strict):
    npi: str = Field(pattern=r"^\d{10}$")
    name: str = Field(min_length=1, max_length=200)


class ClaimLine(_Strict):
    line_number: int = Field(ge=1)
    procedure_code: str = Field(pattern=r"^[A-Z0-9-]{4,13}$")
    units: int = Field(ge=1)
    charge_amount: Money


class Claim(_Strict):
    schema_version: Literal["1.0"]
    synthetic: Literal[True]  # this lab refuses anything not declared synthetic
    claim_id: str = Field(pattern=r"^CLM-\d{8}$")
    claim_type: ClaimType
    member_id: str = Field(pattern=r"^MBR-\d{6}$")
    payer_id: str = Field(pattern=r"^PYR-\d{4}$")
    provider: Provider
    service_from: date
    service_to: date
    submitted_at: AwareDatetime
    currency: Literal["USD"]
    diagnosis_codes: list[Annotated[str, Field(pattern=r"^[A-Z]\d[A-Z0-9](\.[A-Z0-9]{1,4})?$")]]
    lines: list[ClaimLine] = Field(min_length=1, max_length=100)
    total_charge_amount: Money

    @model_validator(mode="after")
    def _check_consistency(self) -> Self:
        # Messages are static on purpose: they must never echo claim values.
        if self.service_to < self.service_from:
            raise ValueError("service_to is before service_from")
        if len({line.line_number for line in self.lines}) != len(self.lines):
            raise ValueError("line numbers are not unique")
        if sum(line.charge_amount for line in self.lines) != self.total_charge_amount:
            raise ValueError("total does not equal the sum of lines")
        return self


def safe_errors(error: ValidationError) -> list[dict[str, str]]:
    """Reduce a ValidationError to field path and code, with no input values."""
    result = []
    for item in error.errors(include_input=False, include_url=False):
        loc = [str(part) for part in item["loc"]]
        code = item["type"]
        if code == "extra_forbidden" and loc:
            loc[-1] = "<unexpected field>"  # the name itself is caller-controlled
        if code == "value_error":
            code = str(item["ctx"]["error"])  # one of the static messages above
        result.append({"field": ".".join(loc) or "<document>", "code": code})
    return result[:MAX_REPORTED_ERRORS]
