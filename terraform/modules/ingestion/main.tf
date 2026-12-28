locals {
  prefix = var.common.prefix
  arn    = "arn:aws:sqs:${var.common.region}:${var.common.account}:${local.prefix}"
  queues = {
    ingestion     = { retention = 345600, visibility = 90 } # six times the function timeout
    ingestion-dlq = { retention = 1209600, visibility = null }
    events-dlq    = { retention = 1209600, visibility = null }
  }
  rule_arn = "arn:aws:events:${var.common.region}:${var.common.account}:rule/${local.prefix}-claim-created"
}

# --- claims bucket

resource "aws_s3_bucket" "claims" {
  bucket        = var.bucket_name
  force_destroy = var.force_destroy
}

resource "aws_s3_bucket_versioning" "claims" {
  bucket = aws_s3_bucket.claims.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "claims" {
  bucket = aws_s3_bucket.claims.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_public_access_block" "claims" {
  bucket                  = aws_s3_bucket.claims.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "claims" {
  bucket = aws_s3_bucket.claims.id
  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "claims" {
  bucket = aws_s3_bucket.claims.id
  rule {
    id     = "abort-incomplete-uploads"
    status = "Enabled"
    filter {}
    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }
  }
  depends_on = [aws_s3_bucket_versioning.claims]
}

resource "aws_s3_bucket_notification" "claims" {
  bucket      = aws_s3_bucket.claims.id
  eventbridge = true
}

data "aws_iam_policy_document" "bucket" {
  statement {
    effect    = "Deny"
    actions   = ["s3:*"]
    resources = ["arn:aws:s3:::${var.bucket_name}", "arn:aws:s3:::${var.bucket_name}/*"]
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

resource "aws_s3_bucket_policy" "claims" {
  bucket     = aws_s3_bucket.claims.id
  policy     = data.aws_iam_policy_document.bucket.json
  depends_on = [aws_s3_bucket_public_access_block.claims]
}

# --- queues

resource "aws_sqs_queue" "this" {
  for_each = local.queues

  name                       = "${local.prefix}-${each.key}"
  message_retention_seconds  = each.value.retention
  visibility_timeout_seconds = each.value.visibility
  sqs_managed_sse_enabled    = true
  redrive_policy = each.key != "ingestion" ? null : jsonencode({
    deadLetterTargetArn = "${local.arn}-ingestion-dlq"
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
  dynamic "statement" {
    for_each = {
      for queue, actions in {
        ingestion  = ["sqs:SendMessage", "sqs:GetQueueAttributes", "sqs:GetQueueUrl"]
        events-dlq = ["sqs:SendMessage"]
      } : queue => actions if queue == each.key
    }
    iterator = events
    content {
      sid       = "AllowEventRule"
      actions   = events.value
      resources = ["${local.arn}-${each.key}"]
      principals {
        type        = "Service"
        identifiers = ["events.amazonaws.com"]
      }
      condition {
        test     = "ArnEquals"
        variable = "aws:SourceArn"
        values   = [local.rule_arn]
      }
    }
  }
}

resource "aws_sqs_queue_policy" "this" {
  for_each = local.queues

  queue_url = aws_sqs_queue.this[each.key].id
  policy    = data.aws_iam_policy_document.queue[each.key].json
}

# --- tables

resource "aws_dynamodb_table" "jobs" {
  name         = "${local.prefix}-jobs"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "job_id"

  dynamic "attribute" {
    for_each = ["job_id", "status", "created_at"]
    content {
      name = attribute.value
      type = "S"
    }
  }

  global_secondary_index {
    name            = "status-created-at-index"
    projection_type = "INCLUDE"
    non_key_attributes = [
      "correlation_id", "source_bucket", "source_key", "source_version_id", "event_time", "trace_id",
      "content_sha256", "lease_token", "lease_expires_at", "dispatch_attempts", "processing_attempts",
      "recovery_attempts",
    ]
    key_schema {
      attribute_name = "status"
      key_type       = "HASH"
    }
    key_schema {
      attribute_name = "created_at"
      key_type       = "RANGE"
    }
  }

  point_in_time_recovery {
    enabled = true
  }
}

# One record per state change. No role may update or delete records; TTL removes them.
resource "aws_dynamodb_table" "history" {
  name         = "${local.prefix}-job-history"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "job_id"
  range_key    = "sequence"

  attribute {
    name = "job_id"
    type = "S"
  }
  attribute {
    name = "sequence"
    type = "N"
  }
  ttl {
    attribute_name = "expires_at"
    enabled        = true
  }
  point_in_time_recovery {
    enabled = true
  }
}

# --- upload events

resource "aws_cloudwatch_event_rule" "claims" {
  name        = "${local.prefix}-claim-created"
  description = "Routes new claim JSON objects to the ingestion queue"
  event_pattern = jsonencode({
    source      = ["aws.s3"]
    detail-type = ["Object Created"]
    detail = {
      bucket = { name = [var.bucket_name] }
      object = { key = [{ wildcard = "${var.incoming_prefix}*.json" }] }
    }
  })
}

resource "aws_cloudwatch_event_target" "queue" {
  rule      = aws_cloudwatch_event_rule.claims.name
  target_id = "Target0"
  arn       = "${local.arn}-ingestion"
  dead_letter_config {
    arn = "${local.arn}-events-dlq"
  }
  depends_on = [aws_sqs_queue_policy.this]
}

# --- function

module "function" {
  source = "../lambda_function"

  common      = var.common
  suffix      = "ingestion"
  description = "Validates claim files and records one job per S3 object version"
  handler     = "ingestion.handler.handler"
  role_arn    = var.role_arn
  timeout     = 15
  variables = {
    TABLE_NAME           = aws_dynamodb_table.jobs.name
    AUDIT_TABLE_NAME     = aws_dynamodb_table.history.name
    AUDIT_RETENTION_DAYS = "30"
    MAX_OBJECT_BYTES     = "1048576"
  }
}

resource "aws_lambda_event_source_mapping" "queue" {
  event_source_arn        = "${local.arn}-ingestion"
  function_name           = module.function.name
  batch_size              = 10
  function_response_types = ["ReportBatchItemFailures"]
  scaling_config {
    maximum_concurrency = 5
  }
  depends_on = [aws_sqs_queue.this]
}
