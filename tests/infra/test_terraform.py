"""Checks on the Terraform version that need neither Terraform nor AWS.

`scripts.check_parity` does the full comparison. CI runs it in its own job.
"""

import copy
import json

import pytest

from scripts._template import cdk_template
from scripts.check_parity import UNKNOWN, differences, from_cdk, policy
from scripts.export_dashboard import TARGET, dashboard_template


@pytest.fixture(scope="module")
def described():
    return from_cdk(cdk_template(env="tf"))


def test_dashboard_file_is_current():
    """If this fails: uv run python -m scripts.export_dashboard"""
    assert TARGET.read_text(encoding="utf-8") == dashboard_template()


def test_dashboard_file_has_no_fixed_names():
    text = TARGET.read_text(encoding="utf-8")
    for fixed in ("ai-obs-dev", "ai_obs_dev", "123456789012", "us-east-1", '"dev"'):
        assert fixed not in text


def test_equal_descriptions_have_no_differences(described):
    assert differences(described, copy.deepcopy(described)) == ([], [])


@pytest.mark.parametrize(
    ("name", "change"),
    [
        ("function ai-obs-tf-processor", lambda r: r.update(timeout=1)),
        ("function ai-obs-tf-dispatcher", lambda r: r["variables"].pop("MAX_DISPATCH_ATTEMPTS")),
        ("role ai-obs-tf-reconciler-role", lambda r: r["permissions"].append("more")),
        ("alarm ai-obs-tf-stale-jobs", lambda r: r.update(missing="breaching")),
        ("queue ai-obs-tf-ingestion", lambda r: r.update(policy=[])),
        ("table ai-obs-tf-job-history", lambda r: r.update(ttl=None)),
        ("budget ai-obs-tf-monthly", lambda r: r.update(limit=[99.0, "USD"])),
    ],
)
def test_one_changed_setting_is_found(described, name, change):
    other = copy.deepcopy(described)
    change(other[name])
    found, _ = differences(described, other)
    assert len(found) == 1 and found[0].startswith(name)


def test_missing_and_extra_resources_are_found(described):
    other = copy.deepcopy(described)
    del other["topic ai-obs-tf-alerts"]
    other["queue surprise"] = {}
    found, _ = differences(described, other)
    assert found == [
        "queue surprise: missing in CDK",
        "topic ai-obs-tf-alerts: missing in Terraform",
    ]


def test_unknown_values_are_reported_not_hidden(described):
    other = copy.deepcopy(described)
    other["function ai-obs-tf-ingestion"]["role"] = UNKNOWN
    assert differences(described, other) == ([], ["function ai-obs-tf-ingestion.role"])


def test_policies_compare_by_meaning():
    one = {"Statement": [{"Sid": "A", "Effect": "Allow", "Action": ["x", "y"], "Resource": "r"}]}
    two = {"Statement": [{"Effect": "Allow", "Action": ["y", "x"], "Resource": ["r"]}]}
    wider = {"Statement": [{"Effect": "Allow", "Action": ["y", "x"], "Resource": ["r", "*"]}]}
    assert policy(one) == policy(json.dumps(two))
    assert policy(one) != policy(wider)
