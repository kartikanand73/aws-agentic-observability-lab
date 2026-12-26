import pytest

from infra.config import EnvConfig
from tests.infra.test_stack import build, resources


@pytest.fixture(scope="module")
def template():
    return build()


def named(template, type_, key, name):
    [found] = [p for p in resources(template, type_, phase=2) if p.get(key) == name]
    return found


def actions_for(template, role_fragment):
    """Map each Sid (or the X-Ray statement) to its actions for one role."""
    [policy] = [
        p
        for p in resources(template, "AWS::IAM::Policy", phase=2)
        if role_fragment in p["Roles"][0]["Ref"]
    ]
    result = {}
    for statement in policy["PolicyDocument"]["Statement"]:
        actions = statement["Action"]
        key = statement.get("Sid", "xray")
        result[key] = {actions} if isinstance(actions, str) else set(actions)
        if statement["Resource"] == "*":
            assert key == "xray"
    return result


XRAY = {"xray:PutTraceSegments", "xray:PutTelemetryRecords"}
LOGS = {"logs:CreateLogStream", "logs:PutLogEvents"}


def test_dispatcher_permissions_are_exact(template):
    assert actions_for(template, "DispatcherRole") == {
        "FindJobs": {"dynamodb:Query"},
        "ChangeJobState": {"dynamodb:GetItem", "dynamodb:UpdateItem"},
        "AddHistory": {"dynamodb:PutItem"},
        "PublishJobs": {"sqs:SendMessage"},
        "WriteLogs": LOGS,
        "xray": XRAY,
    }


def test_worker_permissions_are_exact(template):
    assert actions_for(template, "ProcessorRole") == {
        "ReadClaimVersions": {"s3:GetObjectVersion"},
        "ChangeJobState": {"dynamodb:GetItem", "dynamodb:UpdateItem"},
        "AddHistory": {"dynamodb:PutItem"},
        "ConsumeQueue": {
            "sqs:ReceiveMessage",
            "sqs:DeleteMessage",
            "sqs:GetQueueAttributes",
        },
        "WriteLogs": LOGS,
        "xray": XRAY,
    }


def test_scheduler_can_only_invoke_the_dispatcher(template):
    assert actions_for(template, "SchedulerRole") == {"InvokeDispatcher": {"lambda:InvokeFunction"}}
    role = named(template, "AWS::IAM::Role", "RoleName", "ai-obs-dev-scheduler-role")
    [trust] = role["AssumeRolePolicyDocument"]["Statement"]
    assert trust["Principal"] == {"Service": "scheduler.amazonaws.com"}
    assert trust["Condition"] == {"StringEquals": {"aws:SourceAccount": "123456789012"}}


def test_schedule_runs_every_five_minutes(template):
    [schedule] = resources(template, "AWS::Scheduler::Schedule", phase=2)
    assert schedule["Name"] == "ai-obs-dev-dispatch"
    assert schedule["ScheduleExpression"] == "rate(5 minutes)"


def test_status_index_supports_the_dispatcher_query(template):
    tables = resources(template, "AWS::DynamoDB::Table")
    [table] = [t for t in tables if t["TableName"] == "ai-obs-dev-jobs"]
    [index] = table["GlobalSecondaryIndexes"]
    assert [k["AttributeName"] for k in index["KeySchema"]] == ["status", "created_at"]
    # Primary key unchanged: a change would replace the table and delete its data.
    assert table["KeySchema"] == [{"AttributeName": "job_id", "KeyType": "HASH"}]


def test_processing_queue_retry_and_dlq(template):
    queue = named(template, "AWS::SQS::Queue", "QueueName", "ai-obs-dev-processing")
    assert queue["VisibilityTimeout"] == 120
    assert queue["RedrivePolicy"]["maxReceiveCount"] == 5
    [mapping] = resources(template, "AWS::Lambda::EventSourceMapping", phase=2)
    assert mapping["FunctionResponseTypes"] == ["ReportBatchItemFailures"]


def test_new_functions_trace_actively_and_never_capture_payloads(template):
    functions = resources(template, "AWS::Lambda::Function", phase=2)
    assert {f["FunctionName"] for f in functions} == {
        "ai-obs-dev-dispatcher",
        "ai-obs-dev-processor",
    }
    for function in functions:
        assert function["Runtime"] == "python3.12"
        assert function["TracingConfig"] == {"Mode": "Active"}
        assert function["Environment"]["Variables"]["POWERTOOLS_TRACER_CAPTURE_RESPONSE"] == "false"


def test_only_the_worker_queue_has_no_service_grant(template):
    """The dispatcher sends through its role, so the queue policy allows nobody extra."""
    for policy in resources(template, "AWS::SQS::QueuePolicy", phase=2):
        assert {s["Effect"] for s in policy["PolicyDocument"]["Statement"]} == {"Deny"}


@pytest.mark.parametrize(
    "unsafe",
    [
        {"dispatch_lease_seconds": 60},
        {"processing_lease_seconds": 20},
        {"processing_lease_seconds": 120},
        {"queued_lease_seconds": 600},
    ],
)
def test_unsafe_lease_settings_are_refused(unsafe):
    with pytest.raises(ValueError, match=r"lease|outlast"):
        EnvConfig(env_name="dev", log_retention_days=14, **unsafe)
