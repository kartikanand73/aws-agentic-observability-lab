"""Every Phase 2 scenario again with the audit history on, checking the history after each one."""

import json

import pytest

from tests.unit import test_hardening as phase5
from tests.unit import test_processing_pipeline as phase2

logs = phase2.logs
globals().update({n: f for n, f in vars(phase2).items() if n.startswith("test_")})


@pytest.fixture
def pipeline(monkeypatch, audited):
    yield audited
    jobs = {j["job_id"]: j for j in audited.jobs()}
    by_job: dict = {}
    for record in audited.history():
        by_job.setdefault(record["job_id"], []).append(record)
    for job_id, records in by_job.items():
        numbers = [int(r["sequence"]) for r in records]
        # One scenario copies jobs without ingesting them, so a history may start at 2.
        assert numbers == list(range(numbers[0], numbers[0] + len(records)))
        for earlier, later in zip(records, records[1:], strict=False):
            assert later["previous_state"] == earlier["new_state"]
        assert int(jobs[job_id]["audit_sequence"]) == numbers[-1]
        assert jobs[job_id]["status"] == records[-1]["new_state"]
    assert "CLM-" not in json.dumps(audited.history(), default=str)


audited = phase5.audited
