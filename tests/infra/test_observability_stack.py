import json
import re
from pathlib import Path

import pytest

from infra.config import EnvConfig, load_config
from shared.metric_catalog import CATALOG, NAMESPACE
from tests.infra.test_processing_stack import LOGS, XRAY
from tests.infra.test_stack import build, resources

BILLED_PER_VALUE = {"correlation_id", "job_id", "session_id", "trace_id"}


@pytest.fixture(scope="module")
def template():
    return build(analyzer="agentcore")


@pytest.fixture(scope="module")
def alarms(template):
    found = resources(template, "AWS::CloudWatch::Alarm")
    return {a["AlarmName"].removeprefix("ai-obs-dev-"): a for a in found}


def app_metrics(alarm_or_widget):
    """Every (name, dimensions) from our namespace, however deeply nested."""
    text = json.dumps(alarm_or_widget)
    return set(re.findall(r'"MetricName": "(\w+)", "Namespace": "' + NAMESPACE, text))


def test_reconciler_can_only_read(template):
    policies = resources(template, "AWS::IAM::Policy", phase=4)
    [policy] = [p for p in policies if "ReconcilerRole" in p["Roles"][0]["Ref"]]
    granted = {
        s.get("Sid", "xray"): set(s["Action"]) if isinstance(s["Action"], list) else {s["Action"]}
        for s in policy["PolicyDocument"]["Statement"]
    }
    assert granted == {
        "FindJobs": {"dynamodb:Query"},
        "LookUpJobs": {"dynamodb:BatchGetItem"},
        "ListClaimVersions": {"s3:ListBucketVersions"},
        "WriteLogs": LOGS,
        "xray": XRAY,
    }


def test_every_requested_alarm_exists(alarms):
    functions = ("ingestion", "dispatcher", "processor", "reconciler")
    assert set(alarms) == {
        *[f"{q}-dlq-not-empty" for q in ("ingestion", "events", "processing")],
        *[f"{q}-queue-age" for q in ("ingestion", "processing")],
        *[f"{f}-{kind}" for f in functions for kind in ("errors", "throttles")],
        "dispatcher-not-running",
        "reconciler-not-running",
        "agent-failures",
        "agent-latency",
        "stale-jobs",
        "jobs-failed",
        "publish-failures",
        "missing-ingestions",
        "dynamodb-throttles",
        "end-to-end-latency",
    }


def test_every_alarm_tells_someone_about_trouble_and_recovery(alarms):
    for alarm in alarms.values():
        assert alarm["AlarmActions"] == alarm["OKActions"]
        assert "Alerts" in json.dumps(alarm["AlarmActions"])


def test_only_missing_runs_treat_silence_as_a_problem(alarms):
    """Otherwise an idle lab would raise false alarms."""
    breaching = {n for n, a in alarms.items() if a["TreatMissingData"] == "breaching"}
    assert breaching == {"dispatcher-not-running", "reconciler-not-running"}
    assert {a["TreatMissingData"] for a in alarms.values()} == {"breaching", "notBreaching"}


def test_missing_runs_are_counted_as_zero(alarms):
    """Found live: with missing data alone, a stopped dispatcher took far too long to report."""
    for name in ("dispatcher-not-running", "reconciler-not-running"):
        expressions = [m.get("Expression") for m in alarms[name]["Metrics"]]
        assert "FILL(runs, 0)" in expressions


def test_one_stale_check_is_not_an_alarm(alarms):
    assert alarms["stale-jobs"]["EvaluationPeriods"] == 2


def test_thresholds_are_configurable():
    changed = build(alarms={"agent_latency_p95_ms": 1234})
    found = resources(changed, "AWS::CloudWatch::Alarm")
    assert [a["Threshold"] for a in found if a["AlarmName"].endswith("agent-latency")] == [1234]


@pytest.mark.parametrize("bad", [{"nonsense": 1}, {"stale_jobs": 0}, {"stale_jobs": "2"}])
def test_bad_alarm_settings_are_refused(bad):
    with pytest.raises(ValueError, match="alarm"):
        load_config({"alarms": bad}.get)


def test_retries_do_not_trip_the_queue_age_alarm():
    config = load_config({"analyzer": "agentcore"}.get)
    assert config.alarms.processing_queue_age_seconds > config.processing_visibility_seconds


def test_only_alarms_and_budgets_of_this_account_may_publish(template):
    [policy] = resources(template, "AWS::SNS::TopicPolicy")
    statements = policy["PolicyDocument"]["Statement"]
    allowed = [s for s in statements if s["Effect"] == "Allow"]
    services = {s["Principal"]["Service"] for s in allowed}
    assert services == {"cloudwatch.amazonaws.com", "budgets.amazonaws.com"}
    for statement in allowed:
        assert statement["Condition"] == {"StringEquals": {"aws:SourceAccount": "123456789012"}}
    [deny] = [s for s in statements if s["Effect"] == "Deny"]
    assert deny["Condition"] == {"Bool": {"aws:SecureTransport": "false"}}


def test_budget_only_alerts(template):
    [budget] = resources(template, "AWS::Budgets::Budget")
    assert budget["Budget"]["BudgetLimit"] == {"Amount": 10, "Unit": "USD"}
    assert budget["Budget"]["CostFilters"] == {
        "TagKeyValue": ["user:project$aws-agentic-observability-lab"]
    }
    kinds = {s["SubscriptionType"] for n in budget["NotificationsWithSubscribers"]
             for s in n["Subscribers"]}  # fmt: skip
    assert kinds == {"SNS"}  # no email address in the template


def dashboard_text(template):
    [dashboard] = resources(template, "AWS::CloudWatch::Dashboard")
    body = dashboard["DashboardBody"]
    parts = body["Fn::Join"][1] if isinstance(body, dict) else [body]
    return "".join(p if isinstance(p, str) else "TOKEN" for p in parts)


def test_dashboard_has_four_sections_and_labels_every_source(template):
    widgets = json.loads(dashboard_text(template))["widgets"]
    headings = [w["properties"]["markdown"] for w in widgets if w["type"] == "text"]
    assert headings[1:] == [
        "## Business operations",
        "## Infrastructure",
        "## AgentCore",
        "## Workflow reliability",
    ]
    for widget in widgets:
        if widget["type"] == "metric":
            text = json.dumps(widget)
            uses_app, uses_aws = NAMESPACE in text, '"AWS/' in text
            assert ("[App]" in text) == uses_app, widget["properties"]["title"]
            assert ("[AWS]" in text) == uses_aws, widget["properties"]["title"]


def test_dashboard_shows_every_metric_the_application_publishes(template):
    text = dashboard_text(template)
    # Skipped on purpose: valid claims are received minus rejected; sends equal dispatches.
    missing = {name for name in CATALOG if f'"{name}"' not in text}
    assert missing <= {"ClaimsIngested", "JobsDispatched", "ToolFailures"}


def test_no_dimension_can_grow_with_traffic(template, alarms):
    text = dashboard_text(template) + json.dumps(alarms)
    assert not any(f'"{name}"' in text for name in BILLED_PER_VALUE)


def test_strands_metrics_with_one_series_per_call_are_off(template):
    [runtime] = resources(template, "AWS::BedrockAgentCore::Runtime")
    assert runtime["EnvironmentVariables"]["OTEL_METRICS_EXPORTER"] == "none"


def test_fault_injection_is_absent_by_default(template):
    assert "FAULT_INJECTION" not in json.dumps(template.to_json())


def test_fault_injection_must_be_requested_and_is_dev_only():
    on = json.dumps(build(fault_injection="true").to_json())
    assert on.count('"FAULT_INJECTION": "enabled"') == 3  # dispatcher, worker and agent
    with pytest.raises(ValueError, match="dev environment only"):
        load_config({"env": "prod", "fault_injection": "true"}.get)
    with pytest.raises(ValueError, match="true or false"):
        load_config({"fault_injection": "yes"}.get)
    assert EnvConfig(env_name="prod", log_retention_days=14).fault_environment == {}


def test_docs_cover_every_metric_and_alarm(alarms):
    docs = Path(__file__).resolve().parents[2] / "docs"
    catalog = (docs / "metrics.md").read_text(encoding="utf-8")
    for name, metric in CATALOG.items():
        assert f"| `{name}` |" in catalog
        assert metric.meaning in catalog
    runbook = (docs / "runbook.md").read_text(encoding="utf-8").splitlines()
    for name, alarm in alarms.items():
        assert alarm["AlarmDescription"].endswith(f"docs/runbook.md#{name}")
        assert f"### {name}" in runbook


def test_alarms_can_be_switched_off():
    template = build(alarms_enabled="false")
    assert resources(template, "AWS::CloudWatch::Alarm") == []
    assert resources(template, "AWS::Budgets::Budget") == []
    assert resources(template, "AWS::CloudWatch::Dashboard")
    assert resources(template, "AWS::SNS::Topic")
