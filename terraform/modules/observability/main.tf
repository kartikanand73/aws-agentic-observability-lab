locals {
  prefix    = var.common.prefix
  topic_arn = "arn:aws:sns:${var.common.region}:${var.common.account}:${local.prefix}-alerts"
}

module "reconciler" {
  source = "../lambda_function"

  common      = var.common
  suffix      = "reconciler"
  description = "Reports unfinished jobs that are past their expected time; changes none"
  handler     = "reconciler.handler.handler"
  role_arn    = var.role_arns["reconciler"]
  timeout     = 60
  variables = {
    TABLE_NAME             = var.jobs_table
    STATUS_INDEX_NAME      = var.status_index
    BUCKET_NAME            = var.bucket
    INCOMING_PREFIX        = var.incoming_prefix
    INTAKE_GRACE_SECONDS   = "900"
    INTAKE_LOOKBACK_HOURS  = "168"
    INTAKE_MAX_VERSIONS    = "10000"
    INGESTED_WAIT_SECONDS  = "900"
    RECOVERY_GRACE_SECONDS = "600"
    MAX_RECOVERY_ATTEMPTS  = "3"
  }
}

resource "aws_scheduler_schedule" "reconcile" {
  name                = "${local.prefix}-reconcile"
  description         = "Starts the reconciler"
  schedule_expression = "rate(5 minutes)"
  flexible_time_window {
    mode = "OFF"
  }
  target {
    arn      = "arn:aws:lambda:${var.common.region}:${var.common.account}:function:${module.reconciler.name}"
    role_arn = var.role_arns["reconciler_schedule"]
    retry_policy {
      maximum_event_age_in_seconds = 240
      maximum_retry_attempts       = 2
    }
  }
}

# Alarms publish here. Subscriptions are made by hand, so no email address is stored in code or state.
resource "aws_sns_topic" "alerts" {
  name         = "${local.prefix}-alerts"
  display_name = "${local.prefix} alerts"
}

data "aws_iam_policy_document" "alerts" {
  statement {
    sid       = "AllowPublishThroughSSLOnly"
    effect    = "Deny"
    actions   = ["sns:Publish"]
    resources = [local.topic_arn]
    principals {
      type        = "*"
      identifiers = ["*"]
    }
    condition {
      test     = "Bool"
      variable = "aws:SecureTransport"
      values   = ["false"]
    }
  }
  dynamic "statement" {
    for_each = { AllowAlarmsInThisAccount = "cloudwatch", AllowBudgetsInThisAccount = "budgets" }
    content {
      sid       = statement.key
      actions   = ["sns:Publish"]
      resources = [local.topic_arn]
      principals {
        type        = "Service"
        identifiers = ["${statement.value}.amazonaws.com"]
      }
      condition {
        test     = "StringEquals"
        variable = "aws:SourceAccount"
        values   = [var.common.account]
      }
    }
  }
}

resource "aws_sns_topic_policy" "alerts" {
  arn    = aws_sns_topic.alerts.arn
  policy = data.aws_iam_policy_document.alerts.json
}

# Counts resources with this lab's project tag. Alerts only: it never stops anything.
resource "aws_budgets_budget" "monthly" {
  name         = "${local.prefix}-monthly"
  budget_type  = "COST"
  limit_amount = tostring(var.monthly_budget_usd)
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  cost_filter {
    name   = "TagKeyValue"
    values = ["user:project$aws-agentic-observability-lab"]
  }

  dynamic "notification" {
    for_each = { 50 = "ACTUAL", 80 = "ACTUAL", 100 = "FORECASTED" }
    content {
      comparison_operator       = "GREATER_THAN"
      threshold                 = notification.key
      threshold_type            = "PERCENTAGE"
      notification_type         = notification.value
      subscriber_sns_topic_arns = [local.topic_arn]
    }
  }
  depends_on = [aws_sns_topic_policy.alerts]
}

# scripts.export_dashboard writes this file from the CDK definition, so there is one dashboard to maintain.
resource "aws_cloudwatch_dashboard" "operations" {
  dashboard_name = "${local.prefix}-operations"
  dashboard_body = templatefile("${path.module}/dashboard.json.tftpl", {
    prefix            = local.prefix
    environment       = var.common.environment
    region            = var.common.region
    account           = var.common.account
    agent_name        = var.agent_name
    agent_runtime_arn = var.agent_runtime_arn
  })
  depends_on = [aws_cloudwatch_metric_alarm.simple, aws_cloudwatch_metric_alarm.expression]
}
