# Every role and permission in one place. Each function gets only the actions it uses.

locals {
  role_arn     = "arn:aws:iam::${var.account}:role/${var.prefix}"
  claims       = "${var.arns.bucket}/${var.incoming_prefix}*"
  status_index = "${var.arns.jobs}/index/status-created-at-index"
  read_queue   = ["sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:GetQueueAttributes"]
  change_job   = ["dynamodb:GetItem", "dynamodb:UpdateItem"]

  functions = {
    ingestion = {
      ReadClaimVersions = { actions = ["s3:GetObjectVersion"], resource = local.claims }
      CreateJobs        = { actions = ["dynamodb:PutItem"], resource = var.arns.jobs }
      AddHistory        = { actions = ["dynamodb:PutItem"], resource = var.arns.history }
      ConsumeQueue      = { actions = local.read_queue, resource = var.arns.ingestion_queue }
    }
    dispatcher = {
      FindJobs       = { actions = ["dynamodb:Query"], resource = local.status_index }
      ChangeJobState = { actions = local.change_job, resource = var.arns.jobs }
      AddHistory     = { actions = ["dynamodb:PutItem"], resource = var.arns.history }
      PublishJobs    = { actions = ["sqs:SendMessage"], resource = var.arns.processing_queue }
    }
    processor = {
      ReadClaimVersions = { actions = ["s3:GetObjectVersion"], resource = local.claims }
      ChangeJobState    = { actions = local.change_job, resource = var.arns.jobs }
      AddHistory        = { actions = ["dynamodb:PutItem"], resource = var.arns.history }
      ConsumeQueue      = { actions = local.read_queue, resource = var.arns.processing_queue }
    }
    reconciler = {
      FindJobs          = { actions = ["dynamodb:Query"], resource = local.status_index }
      LookUpJobs        = { actions = ["dynamodb:BatchGetItem"], resource = var.arns.jobs }
      ListClaimVersions = { actions = ["s3:ListBucketVersions"], resource = var.arns.bucket }
    }
  }

  schedulers = {
    dispatcher = { role = "scheduler", sid = "InvokeDispatcher" }
    reconciler = { role = "reconcile-scheduler", sid = "InvokeReconciler" }
  }
}

data "aws_iam_policy_document" "lambda_trust" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["lambda.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "function" {
  for_each = local.functions

  name               = "${var.prefix}-${each.key}-role"
  assume_role_policy = data.aws_iam_policy_document.lambda_trust.json
}

data "aws_iam_policy_document" "function" {
  for_each = local.functions

  dynamic "statement" {
    for_each = each.value
    content {
      sid       = statement.key
      actions   = statement.value.actions
      resources = [statement.value.resource]
    }
  }
  statement {
    sid       = "WriteLogs"
    actions   = ["logs:CreateLogStream", "logs:PutLogEvents"]
    resources = ["arn:aws:logs:${var.region}:${var.account}:log-group:/aws/lambda/${var.prefix}-${each.key}:*"]
  }
  statement {
    sid       = "WriteTraces"
    actions   = ["xray:PutTraceSegments", "xray:PutTelemetryRecords"]
    resources = ["*"] # X-Ray write actions have no resource-level scoping
  }
}

resource "aws_iam_role_policy" "function" {
  for_each = local.functions

  name   = "permissions"
  role   = aws_iam_role.function[each.key].name
  policy = data.aws_iam_policy_document.function[each.key].json
}

# Separate, because the agent's ARN contains an ID that AWS creates.
resource "aws_iam_role_policy" "invoke_agent" {
  count = var.uses_agent ? 1 : 0

  name = "invoke-agent"
  role = aws_iam_role.function["processor"].name
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      for sid, resource in {
        InvokeAgent         = var.agent_runtime_arn
        InvokeAgentEndpoint = "${var.agent_runtime_arn}/runtime-endpoint/DEFAULT"
        } : {
        Sid      = sid
        Effect   = "Allow"
        Action   = "bedrock-agentcore:InvokeAgentRuntime"
        Resource = resource
      }
    ]
  })
}

# --- schedules

data "aws_iam_policy_document" "scheduler_trust" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["scheduler.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [var.account]
    }
  }
}

resource "aws_iam_role" "scheduler" {
  for_each = local.schedulers

  name               = "${var.prefix}-${each.value.role}-role"
  assume_role_policy = data.aws_iam_policy_document.scheduler_trust.json
}

data "aws_iam_policy_document" "scheduler" {
  for_each = local.schedulers

  statement {
    sid       = each.value.sid
    actions   = ["lambda:InvokeFunction"]
    resources = ["arn:aws:lambda:${var.region}:${var.account}:function:${var.prefix}-${each.key}"]
  }
}

resource "aws_iam_role_policy" "scheduler" {
  for_each = local.schedulers

  name   = "permissions"
  role   = aws_iam_role.scheduler[each.key].name
  policy = data.aws_iam_policy_document.scheduler[each.key].json
}

# --- agent

data "aws_iam_policy_document" "agent_trust" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["bedrock-agentcore.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [var.account]
    }
    condition {
      test     = "ArnLike"
      variable = "aws:SourceArn"
      values   = ["arn:aws:bedrock-agentcore:${var.region}:${var.account}:*"]
    }
  }
}

data "aws_iam_policy_document" "agent" {
  statement {
    sid     = "CallOneModel"
    actions = ["bedrock:InvokeModel", "bedrock:InvokeModelWithResponseStream"]
    resources = concat(
      ["arn:aws:bedrock:${var.region}:${var.account}:inference-profile/us.amazon.nova-2-lite-v1:0"],
      # The inference profile may run the model in any of these regions.
      [for r in ["us-east-1", "us-east-2", "us-west-2"] : "arn:aws:bedrock:${r}::foundation-model/amazon.nova-2-lite-v1:0"],
    )
  }
  statement {
    sid       = "ReadClaimVersions"
    actions   = ["s3:GetObjectVersion"]
    resources = [local.claims]
  }
  statement {
    sid       = "WriteOwnLogs"
    actions   = ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:DescribeLogStreams", "logs:PutLogEvents"]
    resources = ["arn:aws:logs:${var.region}:${var.account}:log-group:/aws/bedrock-agentcore/runtimes/${var.agent_name}-*"]
  }
  statement {
    sid       = "WriteTraces"
    actions   = ["xray:PutTraceSegments", "xray:PutTelemetryRecords", "xray:GetSamplingRules", "xray:GetSamplingTargets"]
    resources = ["*"]
  }
}

resource "aws_iam_role" "agent" {
  count = var.uses_agent ? 1 : 0

  name               = "${var.prefix}-claim-agent-role"
  assume_role_policy = data.aws_iam_policy_document.agent_trust.json
}

resource "aws_iam_role_policy" "agent" {
  count = var.uses_agent ? 1 : 0

  name   = "permissions"
  role   = aws_iam_role.agent[0].name
  policy = data.aws_iam_policy_document.agent.json
}
