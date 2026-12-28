locals {
  prefix    = var.common.prefix
  arn       = "arn:aws:sqs:${var.common.region}:${var.common.account}:${local.prefix}"
  queue_url = "https://sqs.${var.common.region}.amazonaws.com/${var.common.account}/${local.prefix}-processing"
  queues = {
    processing     = { retention = 345600, visibility = var.worker.visibility_timeout }
    processing-dlq = { retention = 1209600, visibility = null }
  }
  shared_variables = {
    TABLE_NAME           = var.jobs_table
    AUDIT_TABLE_NAME     = var.history_table
    AUDIT_RETENTION_DAYS = "30"
    QUEUED_LEASE_SECONDS = tostring(var.worker.queued_lease)
  }
}

resource "aws_sqs_queue" "this" {
  for_each = local.queues

  name                       = "${local.prefix}-${each.key}"
  message_retention_seconds  = each.value.retention
  visibility_timeout_seconds = each.value.visibility
  sqs_managed_sse_enabled    = true
  redrive_policy = each.key != "processing" ? null : jsonencode({
    deadLetterTargetArn = "${local.arn}-processing-dlq"
    maxReceiveCount     = 5
  })
}

data "aws_iam_policy_document" "queue" {
  for_each = local.queues

  statement {
    effect    = "Deny"
    actions   = ["sqs:*"]
    resources = ["${local.arn}-${each.key}"]
    principals {
      type        = "AWS"
      identifiers = ["*"]
    }
    condition {
      test     = "Bool"
      variable = "aws:SecureTransport"
      values   = ["false"]
    }
  }
}

resource "aws_sqs_queue_policy" "this" {
  for_each = local.queues

  queue_url = aws_sqs_queue.this[each.key].id
  policy    = data.aws_iam_policy_document.queue[each.key].json
}

module "dispatcher" {
  source = "../lambda_function"

  common      = var.common
  suffix      = "dispatcher"
  description = "Queues waiting jobs and recovers abandoned ones"
  handler     = "dispatcher.handler.handler"
  role_arn    = var.role_arns["dispatcher"]
  timeout     = 60
  variables = merge(local.shared_variables, {
    STATUS_INDEX_NAME             = var.status_index
    PROCESSING_QUEUE_URL          = local.queue_url
    DISPATCH_LEASE_SECONDS        = "120"
    MAX_RECOVERY_ATTEMPTS         = "3"
    MAX_JOBS_PER_RUN              = tostring(var.worker.max_jobs_per_run)
    MAX_DISPATCH_ATTEMPTS         = "8"
    DISPATCH_BACKOFF_BASE_SECONDS = "300"
    DISPATCH_BACKOFF_CAP_SECONDS  = "3600"
  })
}

module "processor" {
  source = "../lambda_function"

  common      = var.common
  suffix      = "processor"
  description = "Analyzes one claim per job and commits a single result"
  handler     = "processing.handler.handler"
  role_arn    = var.role_arns["processor"]
  timeout     = var.worker.timeout
  variables = merge(
    local.shared_variables,
    {
      PROCESSING_LEASE_SECONDS = tostring(var.worker.processing_lease)
      MAX_RECEIVE_COUNT        = "5"
      CLAIM_REVIEW_THRESHOLD   = var.claim_review_threshold
    },
    var.analyzer != "agentcore" ? {} : {
      ANALYZER              = var.analyzer
      AGENT_RUNTIME_ARN     = var.agent_runtime_arn
      AGENT_TIMEOUT_SECONDS = "100"
    },
  )
}

resource "aws_lambda_event_source_mapping" "queue" {
  event_source_arn        = "${local.arn}-processing"
  function_name           = module.processor.name
  batch_size              = var.worker.batch_size
  function_response_types = ["ReportBatchItemFailures"]
  scaling_config {
    maximum_concurrency = 5
  }
  depends_on = [aws_sqs_queue.this]
}

resource "aws_scheduler_schedule" "dispatch" {
  name                = "${local.prefix}-dispatch"
  description         = "Starts the dispatcher"
  schedule_expression = "rate(5 minutes)"
  flexible_time_window {
    mode = "OFF"
  }
  target {
    arn      = "arn:aws:lambda:${var.common.region}:${var.common.account}:function:${module.dispatcher.name}"
    role_arn = var.role_arns["dispatcher_schedule"]
    retry_policy {
      maximum_event_age_in_seconds = 240 # late starts are pointless once the next one is due
      maximum_retry_attempts       = 2
    }
  }
}
