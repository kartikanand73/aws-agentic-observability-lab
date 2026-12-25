import json

import pytest
from pydantic import ValidationError

from shared.models import Claim, safe_errors
from tests.unit.conftest import CLAIMS_DIR

FILES = sorted(CLAIMS_DIR.glob("*.json"))


def errors_for(claim):
    with pytest.raises(ValidationError) as caught:
        Claim.model_validate_json(json.dumps(claim))
    return safe_errors(caught.value)


def test_there_are_ten_synthetic_files():
    assert len(FILES) == 10
    assert all(json.loads(f.read_text(encoding="utf-8"))["synthetic"] is True for f in FILES)


@pytest.mark.parametrize("path", FILES, ids=lambda p: p.stem)
def test_file_validity_matches_its_name(path):
    if "invalid" in path.name:
        with pytest.raises(ValidationError):
            Claim.model_validate_json(path.read_bytes())
    else:
        Claim.model_validate_json(path.read_bytes())


@pytest.mark.parametrize(
    ("change", "field", "code"),
    [
        ({"synthetic": False}, "synthetic", "literal_error"),
        ({"schema_version": "2.0"}, "schema_version", "literal_error"),
        ({"member_id": "123-45-6789"}, "member_id", "string_pattern_mismatch"),
        ({"lines": []}, "lines", "too_short"),
        ({"total_charge_amount": "1.00"}, "<document>", "total does not equal the sum of lines"),
        ({"service_to": "2020-01-01"}, "<document>", "service_to is before service_from"),
    ],
)
def test_rejections(claim, change, field, code):
    assert {"field": field, "code": code} in errors_for(claim | change)


def test_units_must_be_a_number_not_a_string(claim):
    claim["lines"][0]["units"] = "1"
    assert errors_for(claim) == [{"field": "lines.0.units", "code": "int_type"}]


def test_errors_never_contain_values_or_unknown_field_names(claim):
    text = json.dumps(errors_for(claim | {"member_id": "SECRET-VALUE", "Jane Doe": "x"}))
    assert "SECRET-VALUE" not in text
    assert "Jane Doe" not in text


def test_error_list_is_capped(claim):
    assert len(errors_for(claim | {f"extra{i}": i for i in range(50)})) == 20
