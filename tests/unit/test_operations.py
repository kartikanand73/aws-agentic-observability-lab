"""The scripts that deploy, export and clean up."""

import boto3
from moto import mock_aws

from scripts._common import terraform_outputs
from scripts.export_evidence import clean
from scripts.tf import terraform_owns
from scripts.verify_cleanup import lines


def jobs_table(env, *tags):
    boto3.client("dynamodb").create_table(
        TableName=f"ai-obs-{env}-jobs",
        KeySchema=[{"AttributeName": "job_id", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "job_id", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
        Tags=[{"Key": k, "Value": v} for k, v in tags],
    )


def test_the_owner_of_an_environment_is_known():
    """Each deploy script refuses an environment that belongs to the other tool."""
    with mock_aws():
        session = boto3.Session()
        assert not terraform_owns(session, "dev")
        jobs_table("dev", ("project", "lab"))
        jobs_table("tf", ("managed-by", "terraform"))
        assert not terraform_owns(session, "dev")
        assert terraform_owns(session, "tf")


def test_exported_text_has_no_account_or_key_id():
    text = 'arn:aws:iam::210987654321:role/x "ASIAABCDEFGHIJKLMNOP" "AKIAABCDEFGHIJKLMNOP" keep'
    assert clean(text, "210987654321") == (
        'arn:aws:iam::<account>:role/x "<access key id>" "<access key id>" keep'
    )


def test_cleanup_report_names_what_is_left():
    assert list(lines({"SQS queues": [], "Alarms": ["a", "b"]})) == [
        "  SQS queues             none",
        "  Alarms                 2",
        "      a",
        "      b",
    ]


def test_no_terraform_state_means_no_outputs(monkeypatch, tmp_path):
    monkeypatch.setattr("scripts._common.TERRAFORM", tmp_path)
    assert terraform_outputs() == {}
