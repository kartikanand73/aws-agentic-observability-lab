import json

import pytest
from botocore.exceptions import ClientError

from ingestion.repository import JobRepository
from shared.correlation import correlation_id_for_message, correlation_id_for_object
from tests.unit.conftest import CLAIMS_DIR


def test_all_sample_files(lab):
    events = [lab.upload(p.read_bytes(), p.name) for p in sorted(CLAIMS_DIR.glob("*.json"))]
    assert lab.run(*events) == []
    statuses = [job["status"] for job in lab.jobs()]
    assert (statuses.count("INGESTED"), statuses.count("REJECTED")) == (7, 3)


def test_job_carries_the_correlation_id(lab, claim, logs):
    event = lab.upload(json.dumps(claim).encode())
    lab.run(event)
    detail = event["detail"]
    expected = correlation_id_for_object(
        detail["bucket"]["name"], detail["object"]["key"], detail["object"]["version-id"]
    )
    [job] = lab.jobs()
    assert job["job_id"] == job["correlation_id"] == expected
    assert job["claim_id"] == claim["claim_id"]
    [ingested] = logs.lines("claim_ingested")
    assert ingested["correlation_id"] == expected


def test_duplicates_across_and_within_batches_create_one_job(lab, claim, logs):
    event = lab.upload(json.dumps(claim).encode())
    lab.run(event)
    [first] = lab.jobs()
    # A redelivery can carry a different event ID; the object version still matches.
    assert lab.run(event, event | {"id": "another-event-id"}) == []
    assert lab.jobs() == [first]
    assert len(logs.lines("duplicate_event")) == 2


def test_new_version_of_same_key_is_a_new_job(lab, claim):
    body = json.dumps(claim).encode()
    lab.run(lab.upload(body), lab.upload(body))
    assert len(lab.jobs()) == 2


@pytest.mark.parametrize("body", [b"{not json", b"", b"\xff\xfe", b"[]"])
def test_unparseable_documents_are_rejected_not_retried(lab, body):
    assert lab.run(lab.upload(body)) == []
    assert lab.jobs()[0]["status"] == "REJECTED"


def test_oversized_object_is_rejected_without_download(lab):
    event = lab.upload(b"{}")
    event["detail"]["object"]["size"] = 1_048_577
    assert lab.run(event) == []
    [job] = lab.jobs()
    assert job["validation_errors"][0]["code"] == "document_too_large"
    assert "content_sha256" not in job


def test_only_bad_messages_fail(lab, claim, logs):
    good = lab.upload(json.dumps(claim).encode())
    assert lab.run("not json", good, {"source": "aws.s3"}) == ["m0", "m2"]
    assert len(lab.jobs()) == 1
    malformed = logs.lines("malformed_event")
    assert malformed[0]["correlation_id"] == correlation_id_for_message("m0")


def test_whole_batch_failure_is_reported_not_raised(lab):
    assert lab.run("bad", "worse") == ["m0", "m1"]


def test_missing_object_is_retried(lab, claim):
    event = lab.upload(json.dumps(claim).encode())
    event["detail"]["object"]["version-id"] = "does-not-exist"
    assert lab.run(event) == ["m0"]
    assert lab.jobs() == []


def test_log_context_does_not_leak_between_records(lab, claim, logs):
    good = lab.upload(json.dumps(claim).encode())
    lab.run(good, "bad")
    [malformed] = logs.lines("malformed_event")
    [completed] = logs.lines("batch_completed")
    assert "source_key" not in malformed
    assert "correlation_id" not in completed


def test_claim_content_never_reaches_the_logs(lab, claim, logs):
    invalid = claim | {"member_id": "LEAKED-MEMBER"}
    lab.run(
        lab.upload(json.dumps(claim).encode(), "a.json"),
        lab.upload(json.dumps(invalid).encode(), "b.json"),
        json.dumps({"id": "LEAKED-BODY"}),
    )
    # Prove all three paths logged, so the absence check below means something.
    assert logs.lines("claim_ingested") and logs.lines("claim_rejected")
    assert logs.lines("malformed_event")
    for secret in ("LEAKED-MEMBER", "LEAKED-BODY", claim["member_id"], claim["provider"]["name"]):
        assert secret not in logs.text


def test_database_errors_are_not_mistaken_for_duplicates():
    class Table:
        def put_item(self, **_):
            code = "ProvisionedThroughputExceededException"
            raise ClientError({"Error": {"Code": code}}, "PutItem")

    with pytest.raises(ClientError):
        JobRepository(Table()).create_if_absent({"job_id": "x"})
