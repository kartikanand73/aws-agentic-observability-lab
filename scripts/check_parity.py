"""Prove that the CDK and Terraform versions describe the same environment.

uv run python -m scripts.check_parity

Compares every setting of every resource, using an offline Terraform plan, so it needs no AWS
account and changes nothing. Differences that are intended are listed in ACCEPTED with their reason.
"""

import json
import shutil
import subprocess
import sys
from collections.abc import Callable
from typing import Any

from scripts._common import ROOT
from scripts._template import cdk_template

TERRAFORM = ROOT / "terraform"
ENVIRONMENT = "tf"
UNKNOWN = "(known after apply)"
Settings = dict[str, Any]
Resources = dict[str, Settings]

ACCEPTED = {
    "s3 bucket ai-obs-tf-artifacts": "CDK keeps the agent package in the shared bootstrap bucket",
    "log group agent": "CDK's deploy script sets its retention; Terraform owns the group",
}


# --- shared normal forms ---


def listed(value: Any) -> list[Any]:
    return value if isinstance(value, list) else [value]


def policy(document: Any) -> Any:
    """Statements as comparable text. Sids and order don't change what a policy allows."""
    if document in (None, UNKNOWN):
        return UNKNOWN
    if isinstance(document, str):
        document = json.loads(document)
    result = []
    for s in document["Statement"]:
        principal = s.get("Principal")
        if principal in ("*", {"AWS": "*"}):
            principal = "*"
        result.append(
            json.dumps(
                {
                    "effect": s["Effect"],
                    "actions": sorted(listed(s["Action"])),
                    "resources": sorted(listed(s.get("Resource", []))),
                    "principal": principal,
                    "condition": {
                        k: {a: sorted(listed(b)) for a, b in v.items()}
                        for k, v in s.get("Condition", {}).items()
                    },
                },
                sort_keys=True,
            )
        )
    return sorted(result)


def dimensions(items: Any) -> Settings:
    if isinstance(items, list):
        return {d["Name"]: d["Value"] for d in items}
    return dict(items or {})


# --- CDK ---


def from_cdk(template: dict[str, Any]) -> Resources:
    found: Resources = {}

    def add(kind: str, name: str, **settings: Any) -> None:
        found.setdefault(f"{kind} {name}", {}).update(settings)

    for r in template["Resources"].values():
        p, kind = r["Properties"], r["Type"].split("::", 1)[1]
        if kind == "S3::Bucket":
            [rule] = p["LifecycleConfiguration"]["Rules"]
            encryption = p["BucketEncryption"]["ServerSideEncryptionConfiguration"][0]
            add(
                "s3 bucket",
                p["BucketName"],
                versioning=p["VersioningConfiguration"]["Status"],
                encryption=encryption["ServerSideEncryptionByDefault"]["SSEAlgorithm"],
                public_access_blocked=sorted(p["PublicAccessBlockConfiguration"].values()),
                ownership=p["OwnershipControls"]["Rules"][0]["ObjectOwnership"],
                abort_uploads_days=rule["AbortIncompleteMultipartUpload"]["DaysAfterInitiation"],
                eventbridge=p["NotificationConfiguration"]["EventBridgeConfiguration"][
                    "EventBridgeEnabled"
                ],
            )
        elif kind == "S3::BucketPolicy":
            add("s3 bucket", p["Bucket"], policy=policy(p["PolicyDocument"]))
        elif kind == "SQS::Queue":
            add(
                "queue",
                p["QueueName"],
                retention=p["MessageRetentionPeriod"],
                visibility=p.get("VisibilityTimeout", 30),
                encrypted=p["SqsManagedSseEnabled"],
                redrive=p.get("RedrivePolicy"),
            )
        elif kind == "SQS::QueuePolicy":
            add("queue", p["Queues"][0].split("/")[-1], policy=policy(p["PolicyDocument"]))
        elif kind == "DynamoDB::Table":
            keys = {k["KeyType"]: k["AttributeName"] for k in p["KeySchema"]}
            add(
                "table",
                p["TableName"],
                billing=p["BillingMode"],
                keys=[keys["HASH"], keys.get("RANGE")],
                attributes={
                    a["AttributeName"]: a["AttributeType"] for a in p["AttributeDefinitions"]
                },
                backups=p["PointInTimeRecoverySpecification"]["PointInTimeRecoveryEnabled"],
                ttl=p.get("TimeToLiveSpecification", {}).get("AttributeName"),
                indexes=[
                    [
                        i["IndexName"],
                        [k["AttributeName"] for k in i["KeySchema"]],
                        i["Projection"]["ProjectionType"],
                        sorted(i["Projection"]["NonKeyAttributes"]),
                    ]
                    for i in p.get("GlobalSecondaryIndexes", [])
                ],
            )
        elif kind == "Logs::LogGroup":
            add("log group", p["LogGroupName"], retention=p["RetentionInDays"])
        elif kind == "IAM::Role":
            add("role", p["RoleName"], trust=policy(p["AssumeRolePolicyDocument"]))
        elif kind == "IAM::Policy":
            add("role", p["Roles"][0], permissions=policy(p["PolicyDocument"]))
        elif kind == "Lambda::Function":
            logging = p["LoggingConfig"]
            add(
                "function",
                p["FunctionName"],
                description=p["Description"],
                runtime=p["Runtime"],
                architecture=p["Architectures"],
                handler=p["Handler"],
                layers=p["Layers"],
                role=p["Role"],
                timeout=p["Timeout"],
                memory=p["MemorySize"],
                tracing=p["TracingConfig"]["Mode"],
                variables=p["Environment"]["Variables"],
                logging=[
                    logging["LogFormat"],
                    logging["ApplicationLogLevel"],
                    logging["SystemLogLevel"],
                    logging["LogGroup"],
                ],
            )
        elif kind == "Lambda::EventSourceMapping":
            add(
                "queue reader",
                p["FunctionName"],
                queue=p["EventSourceArn"],
                batch=p["BatchSize"],
                partial=p["FunctionResponseTypes"],
                concurrency=p["ScalingConfig"]["MaximumConcurrency"],
            )
        elif kind == "Events::Rule":
            [target] = p["Targets"]
            add(
                "event rule",
                p["Name"],
                description=p["Description"],
                enabled=p["State"] == "ENABLED",
                pattern=p["EventPattern"],
                target=target["Arn"],
                dead_letters=target["DeadLetterConfig"]["Arn"],
            )
        elif kind == "Scheduler::Schedule":
            t = p["Target"]
            add(
                "schedule",
                p["Name"],
                description=p["Description"],
                expression=p["ScheduleExpression"],
                window=p["FlexibleTimeWindow"]["Mode"],
                target=t["Arn"],
                role=t["RoleArn"],
                retry=[
                    t["RetryPolicy"]["MaximumEventAgeInSeconds"],
                    t["RetryPolicy"]["MaximumRetryAttempts"],
                ],
            )
        elif kind == "SNS::Topic":
            add("topic", p["TopicName"], display=p["DisplayName"])
        elif kind == "SNS::TopicPolicy":
            add("topic", p["Topics"][0].split(":")[-1], policy=policy(p["PolicyDocument"]))
        elif kind == "CloudWatch::Alarm":
            add("alarm", p["AlarmName"], **cdk_alarm(p))
        elif kind == "CloudWatch::Dashboard":
            add("dashboard", p["DashboardName"], body=json.loads(p["DashboardBody"]))
        elif kind == "BedrockAgentCore::Runtime":
            code = p["AgentRuntimeArtifact"]["CodeConfiguration"]
            life = p["LifecycleConfiguration"]
            add(
                "agent",
                p["AgentRuntimeName"],
                description=p["Description"],
                entry_point=code["EntryPoint"],
                runtime=code["Runtime"],
                variables=p["EnvironmentVariables"],
                network=p["NetworkConfiguration"]["NetworkMode"],
                lifetime=[life["IdleRuntimeSessionTimeout"], life["MaxLifetime"]],
                role=p["RoleArn"],
            )
        elif kind == "Budgets::Budget":
            b = p["Budget"]
            add(
                "budget",
                b["BudgetName"],
                limit=[float(b["BudgetLimit"]["Amount"]), b["BudgetLimit"]["Unit"]],
                period=[b["BudgetType"], b["TimeUnit"]],
                filters=b["CostFilters"],
                alerts=sorted(
                    [
                        n["Notification"]["Threshold"],
                        n["Notification"]["NotificationType"],
                        n["Notification"]["ComparisonOperator"],
                        n["Subscribers"][0]["Address"],
                    ]
                    for n in p["NotificationsWithSubscribers"]
                ),
            )
        else:
            sys.exit(f"check_parity can't compare {kind} yet. Add it")
    return found


def cdk_alarm(p: dict[str, Any]) -> Settings:
    queries = p.get("Metrics", [])
    single = p if "MetricName" in p else None
    if len(queries) == 1:  # a query for one metric is the same alarm as that metric alone
        stat = queries[0]["MetricStat"]
        single = {**stat["Metric"], "Period": stat["Period"], "Statistic": stat["Stat"]}
    if single:
        metric: Any = [
            single["Namespace"],
            single["MetricName"],
            single["Statistic"],
            single["Period"],
            dimensions(single["Dimensions"]),
        ]
    else:
        metric = {
            q["Id"]: [
                q["MetricStat"]["Metric"]["Namespace"],
                q["MetricStat"]["Metric"]["MetricName"],
                q["MetricStat"]["Stat"],
                q["MetricStat"]["Period"],
                dimensions(q["MetricStat"]["Metric"]["Dimensions"]),
            ]
            for q in queries
            if "MetricStat" in q
        }
        [result] = [q for q in queries if "Expression" in q]
        metric["result"] = [result["Expression"], result["Label"]]
    return {
        "description": p["AlarmDescription"],
        "metric": metric,
        "rule": [p["ComparisonOperator"], p["Threshold"]],
        "periods": [p["DatapointsToAlarm"], p["EvaluationPeriods"]],
        "missing": p["TreatMissingData"],
        "actions": [p["AlarmActions"], p["OKActions"]],
    }


# --- Terraform ---


def offline_plan() -> dict[str, Any]:
    terraform = shutil.which("terraform")
    if not terraform:
        sys.exit("terraform was not found: install version 1.10 or newer")
    package = ROOT / "build" / "agent"
    if not package.exists():  # the content doesn't matter for a comparison of settings
        package.mkdir(parents=True)
        (package / "main.py").touch()
    plan = ROOT / "build" / "parity.tfplan"

    def run(*arguments: str) -> str:
        command = [terraform, f"-chdir={TERRAFORM}", *arguments]
        done = subprocess.run(
            command, capture_output=True, text=True, encoding="utf-8", check=False
        )
        if done.returncode:
            sys.exit(
                f"terraform {arguments[0]} failed:\n{done.stdout[-3000:]}\n{done.stderr[-3000:]}"
            )
        return done.stdout

    run("init", "-input=false", "-backend=false", "-lockfile=readonly")
    settings = ["-var", "offline=true", "-var", f"environment={ENVIRONMENT}"]
    # An empty state file elsewhere, so this never reads the state of a real environment.
    state = ROOT / "build" / "parity.tfstate"
    run("plan", "-input=false", "-refresh=false", "-lock=false", f"-state={state}", *settings,
        f"-out={plan}")  # fmt: skip
    result: dict[str, Any] = json.loads(run("show", "-json", str(plan)))
    plan.unlink()
    return result


def planned(plan: dict[str, Any]) -> list[tuple[str, dict[str, Any]]]:
    """Type and settings of each resource, with a marker for what AWS decides later."""

    def merge(known: Any, unknown: Any) -> Any:
        if unknown is True:
            return UNKNOWN
        if isinstance(unknown, dict) and isinstance(known, dict):
            return {k: merge(known.get(k), unknown.get(k)) for k in {**known, **unknown}}
        if isinstance(unknown, list) and isinstance(known, list):
            padded = unknown + [None] * (len(known) - len(unknown))
            return [merge(k, u) for k, u in zip(known, padded, strict=False)]
        return known

    return [
        (c["type"], merge(c["change"]["after"], c["change"]["after_unknown"]))
        for c in plan["resource_changes"]
        if c["mode"] == "managed"
    ]


def from_terraform(plan: dict[str, Any]) -> Resources:
    found: Resources = {}

    def add(kind: str, name: str, **settings: Any) -> None:
        found.setdefault(f"{kind} {name}", {}).update(settings)

    resources = planned(plan)
    account_suffix = "-123456789012-us-east-1"
    claims = f"ai-obs-{ENVIRONMENT}-claims{account_suffix}"
    addresses = {
        c["address"]: c["change"]["after"]
        for c in plan["resource_changes"]
        if c["mode"] == "managed"
    }
    kinds = {c["address"]: c["type"] for c in plan["resource_changes"]}
    for address, r in addresses.items():
        kind = kinds[address]
        bucket = claims if "module.ingestion" in address else f"ai-obs-{ENVIRONMENT}-artifacts"
        if kind == "aws_s3_bucket":
            add("s3 bucket", bucket)
        elif kind == "aws_s3_bucket_versioning":
            add("s3 bucket", bucket, versioning=r["versioning_configuration"][0]["status"])
        elif kind == "aws_s3_bucket_server_side_encryption_configuration":
            default = r["rule"][0]["apply_server_side_encryption_by_default"][0]
            add("s3 bucket", bucket, encryption=default["sse_algorithm"])
        elif kind == "aws_s3_bucket_public_access_block":
            names = ("block_public_acls", "block_public_policy", "ignore_public_acls",
                     "restrict_public_buckets")  # fmt: skip
            add("s3 bucket", bucket, public_access_blocked=sorted(r[n] for n in names))
        elif kind == "aws_s3_bucket_ownership_controls":
            add("s3 bucket", bucket, ownership=r["rule"][0]["object_ownership"])
        elif kind == "aws_s3_bucket_lifecycle_configuration":
            abort = r["rule"][0]["abort_incomplete_multipart_upload"][0]
            add("s3 bucket", bucket, abort_uploads_days=abort["days_after_initiation"])
        elif kind == "aws_s3_bucket_notification":
            add("s3 bucket", bucket, eventbridge=r["eventbridge"])
        elif kind == "aws_s3_bucket_policy":
            add("s3 bucket", bucket, policy=policy(r["policy"]))
        elif kind == "aws_sqs_queue_policy":
            name = address.split('["')[1].rstrip('"]')
            add("queue", f"ai-obs-{ENVIRONMENT}-{name}", policy=policy(r["policy"]))
        elif kind == "aws_cloudwatch_log_group" and "agentcore" in address:
            add("log group", "agent", retention=r["retention_in_days"])

    simple: dict[str, Callable[[dict[str, Any]], None]] = {
        "aws_sqs_queue": lambda r: add(
            "queue",
            r["name"],
            retention=r["message_retention_seconds"],
            visibility=r["visibility_timeout_seconds"],
            encrypted=r["sqs_managed_sse_enabled"],
            redrive=json.loads(r["redrive_policy"])
            if r["redrive_policy"] not in (None, UNKNOWN)
            else None,
        ),
        "aws_dynamodb_table": lambda r: add(
            "table",
            r["name"],
            billing=r["billing_mode"],
            keys=[r["hash_key"], r["range_key"]],
            attributes={a["name"]: a["type"] for a in r["attribute"]},
            backups=r["point_in_time_recovery"][0]["enabled"],
            ttl=r["ttl"][0]["attribute_name"] if r["ttl"] not in ([], UNKNOWN) else None,
            indexes=[
                [
                    i["name"],
                    [k["attribute_name"] for k in i["key_schema"]],
                    i["projection_type"],
                    sorted(i["non_key_attributes"]),
                ]
                for i in listed(r["global_secondary_index"])
                if i != UNKNOWN
            ],
        ),
        "aws_iam_role": lambda r: add("role", r["name"], trust=policy(r["assume_role_policy"])),
        "aws_lambda_function": lambda r: add(
            "function",
            r["function_name"],
            description=r["description"],
            runtime=r["runtime"],
            architecture=r["architectures"],
            handler=r["handler"],
            layers=r["layers"],
            role=r["role"],
            timeout=r["timeout"],
            memory=r["memory_size"],
            tracing=r["tracing_config"][0]["mode"],
            variables=r["environment"][0]["variables"],
            logging=[
                r["logging_config"][0][k]
                for k in ("log_format", "application_log_level", "system_log_level", "log_group")
            ],
        ),
        "aws_lambda_event_source_mapping": lambda r: add(
            "queue reader",
            r["function_name"],
            queue=r["event_source_arn"],
            batch=r["batch_size"],
            partial=r["function_response_types"],
            concurrency=r["scaling_config"][0]["maximum_concurrency"],
        ),
        "aws_cloudwatch_event_rule": lambda r: add(
            "event rule",
            r["name"],
            description=r["description"],
            enabled=r["state"] in (None, UNKNOWN, "ENABLED"),
            pattern=json.loads(r["event_pattern"]),
        ),
        "aws_cloudwatch_event_target": lambda r: add(
            "event rule",
            r["rule"],
            target=r["arn"],
            dead_letters=r["dead_letter_config"][0]["arn"],
        ),
        "aws_scheduler_schedule": lambda r: add(
            "schedule",
            r["name"],
            description=r["description"],
            expression=r["schedule_expression"],
            window=r["flexible_time_window"][0]["mode"],
            target=r["target"][0]["arn"],
            role=r["target"][0]["role_arn"],
            retry=[
                r["target"][0]["retry_policy"][0]["maximum_event_age_in_seconds"],
                r["target"][0]["retry_policy"][0]["maximum_retry_attempts"],
            ],
        ),
        "aws_sns_topic": lambda r: add("topic", r["name"], display=r["display_name"]),
        "aws_sns_topic_policy": lambda r: add(
            "topic", f"ai-obs-{ENVIRONMENT}-alerts", policy=policy(r["policy"])
        ),
        "aws_cloudwatch_dashboard": lambda r: add(
            "dashboard",
            r["dashboard_name"],
            body=json.loads(r["dashboard_body"]) if r["dashboard_body"] != UNKNOWN else UNKNOWN,
        ),
        "aws_cloudwatch_metric_alarm": lambda r: add("alarm", r["alarm_name"], **tf_alarm(r)),
        "aws_bedrockagentcore_agent_runtime": lambda r: add(
            "agent",
            r["agent_runtime_name"],
            description=r["description"],
            entry_point=r["agent_runtime_artifact"][0]["code_configuration"][0]["entry_point"],
            runtime=r["agent_runtime_artifact"][0]["code_configuration"][0]["runtime"],
            variables=r["environment_variables"],
            network=r["network_configuration"][0]["network_mode"],
            lifetime=[
                r["lifecycle_configuration"][0]["idle_runtime_session_timeout"],
                r["lifecycle_configuration"][0]["max_lifetime"],
            ],
            role=r["role_arn"],
        ),
        "aws_budgets_budget": lambda r: add(
            "budget",
            r["name"],
            limit=[float(r["limit_amount"]), r["limit_unit"]],
            period=[r["budget_type"], r["time_unit"]],
            filters={f["name"]: f["values"] for f in r["cost_filter"]},
            alerts=sorted(
                [
                    n["threshold"],
                    n["notification_type"],
                    n["comparison_operator"],
                    n["subscriber_sns_topic_arns"][0],
                ]
                for n in r["notification"]
            ),
        ),
    }
    for kind, r in resources:
        if kind in simple:
            simple[kind](r)
        elif kind == "aws_cloudwatch_log_group" and r["name"] != UNKNOWN:
            add("log group", r["name"], retention=r["retention_in_days"])
        elif kind == "aws_iam_role_policy" and r["policy"] != UNKNOWN:
            # A role can have several policies here. Together they must equal the CDK one.
            earlier = found.get(f"role {r['role']}", {}).get("permissions", [])
            add("role", r["role"], permissions=sorted([*earlier, *policy(r["policy"])]))
        elif not kind.startswith(("aws_s3_", "aws_sqs_queue_policy", "aws_iam_role_policy",
                                  "aws_cloudwatch_log_group")):  # fmt: skip
            sys.exit(f"check_parity can't compare {kind} yet. Add it")
    return found


def tf_alarm(r: dict[str, Any]) -> Settings:
    if r["metric_name"]:
        metric: Any = [
            r["namespace"],
            r["metric_name"],
            r["statistic"] or r["extended_statistic"],
            r["period"],
            dimensions(r["dimensions"]),
        ]
    else:
        metric = {}
        for q in r["metric_query"]:
            if q["expression"]:
                metric["result"] = [q["expression"], q["label"]]
            else:
                m = q["metric"][0]
                metric[q["id"]] = [
                    m["namespace"], m["metric_name"], m["stat"], m["period"],
                    dimensions(m["dimensions"]),
                ]  # fmt: skip
    return {
        "description": r["alarm_description"],
        "metric": metric,
        "rule": [r["comparison_operator"], r["threshold"]],
        "periods": [r["datapoints_to_alarm"], r["evaluation_periods"]],
        "missing": r["treat_missing_data"],
        "actions": [r["alarm_actions"], r["ok_actions"]],
    }


# --- comparison ---


def compare(cdk: Any, terraform: Any, path: str, later: list[str]) -> list[str]:
    """Differences as text. Values that only AWS can decide are listed in `later` instead."""
    if terraform == UNKNOWN:
        later.append(path)
        return []
    if isinstance(cdk, dict) and isinstance(terraform, dict):
        found = []
        for key in sorted({*cdk, *terraform}):
            where = f"{path}.{key}"
            if key not in terraform:
                found.append(f"{where}: only in CDK ({cdk[key]})")
            elif key not in cdk:
                found.append(f"{where}: only in Terraform ({terraform[key]})")
            else:
                found += compare(cdk[key], terraform[key], where, later)
        return found
    if isinstance(cdk, list) and isinstance(terraform, list) and len(cdk) == len(terraform):
        pairs = zip(cdk, terraform, strict=True)
        return [d for i, (a, b) in enumerate(pairs) for d in compare(a, b, f"{path}[{i}]", later)]
    return [] if cdk == terraform else [f"{path}: CDK {cdk!r}, Terraform {terraform!r}"]


def differences(cdk: Resources, terraform: Resources) -> tuple[list[str], list[str]]:
    later: list[str] = []
    found = []
    for name in sorted({*cdk, *terraform}):
        if name in ACCEPTED:
            continue
        if name not in terraform:
            found.append(f"{name}: missing in Terraform")
        elif name not in cdk:
            found.append(f"{name}: missing in CDK")
        else:
            found += compare(cdk[name], terraform[name], name, later)
    return found, later


def main() -> None:
    cdk = from_cdk(cdk_template(env=ENVIRONMENT))
    terraform = from_terraform(offline_plan())
    found, later = differences(cdk, terraform)
    print(f"{len(cdk)} resources in CDK, {len(terraform)} in Terraform")
    print(f"{len(later)} values can't be compared before AWS creates them:")
    for item in later:
        print(f"  {item}")
    print("Accepted differences:")
    for name, reason in ACCEPTED.items():
        print(f"  {name}: {reason}")
    print(f"Differences: {len(found)}")
    for item in found:
        print(f"  {item}")
    sys.exit(1 if found else 0)


if __name__ == "__main__":
    main()
