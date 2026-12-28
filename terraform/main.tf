data "aws_caller_identity" "current" {
  count = var.offline ? 0 : 1
}

locals {
  account    = var.offline ? "123456789012" : data.aws_caller_identity.current[0].account_id
  prefix     = "ai-obs-${var.environment}"
  uses_agent = var.analyzer == "agentcore"
  incoming   = "claims/incoming/"
  agent_name = replace("${local.prefix}-claim-agent", "-", "_")

  # An agent call takes seconds, so every limit around it is longer than for plain arithmetic.
  worker = local.uses_agent ? {
    timeout            = 120
    processing_lease   = 150
    queued_lease       = 4500
    batch_size         = 1
    max_jobs_per_run   = 50
    visibility_timeout = 720
    } : {
    timeout            = 20
    processing_lease   = 45
    queued_lease       = 3600
    batch_size         = 5
    max_jobs_per_run   = 200
    visibility_timeout = 120
  }

  # Names are fixed, so ARNs can be written before the resources exist. This keeps every permission
  # visible in the plan.
  bucket_name = "${local.prefix}-claims-${local.account}-${var.region}"
  arns = {
    bucket           = "arn:aws:s3:::${local.bucket_name}"
    jobs             = "arn:aws:dynamodb:${var.region}:${local.account}:table/${local.prefix}-jobs"
    history          = "arn:aws:dynamodb:${var.region}:${local.account}:table/${local.prefix}-job-history"
    ingestion_queue  = "arn:aws:sqs:${var.region}:${local.account}:${local.prefix}-ingestion"
    processing_queue = "arn:aws:sqs:${var.region}:${local.account}:${local.prefix}-processing"
  }

  # AWS adds an ID to the runtime's ARN. Offline plans use a stand-in, so everything can be compared.
  agent_runtime_arn = !local.uses_agent ? "" : (
    var.offline
    ? "arn:aws:bedrock-agentcore:${var.region}:${local.account}:runtime/RUNTIME_ID"
    : module.agentcore[0].runtime_arn
  )

  common = {
    prefix             = local.prefix
    environment        = var.environment
    account            = local.account
    region             = var.region
    log_retention_days = var.log_retention_days
    package_path       = data.archive_file.functions.output_path
    package_hash       = data.archive_file.functions.output_base64sha256
    otel_functions     = var.otel_functions
  }
}

# The same source that CDK packages. No code is copied into this folder.
data "archive_file" "functions" {
  type        = "zip"
  source_dir  = "${path.root}/../src"
  output_path = "${path.root}/../build/terraform/functions.zip"
  excludes    = ["**/__pycache__/**", "**/*.pyc"]
}

module "security" {
  source = "./modules/security"

  prefix            = local.prefix
  account           = local.account
  region            = var.region
  arns              = local.arns
  incoming_prefix   = local.incoming
  agent_name        = local.agent_name
  uses_agent        = local.uses_agent
  agent_runtime_arn = local.agent_runtime_arn
}

module "ingestion" {
  source = "./modules/ingestion"

  common          = local.common
  role_arn        = module.security.role_arns["ingestion"]
  bucket_name     = local.bucket_name
  incoming_prefix = local.incoming
  force_destroy   = var.force_destroy
}

module "agentcore" {
  source = "./modules/agentcore"
  count  = local.uses_agent ? 1 : 0

  common                 = local.common
  agent_name             = local.agent_name
  claim_review_threshold = var.claim_review_threshold
  role_arn               = module.security.agent_role_arn
  package_dir            = "${path.root}/../build/agent"
  force_destroy          = var.force_destroy
}

module "processing" {
  source = "./modules/processing"

  common                 = local.common
  worker                 = local.worker
  analyzer               = var.analyzer
  claim_review_threshold = var.claim_review_threshold
  agent_runtime_arn      = local.agent_runtime_arn
  jobs_table             = module.ingestion.jobs_table
  history_table          = module.ingestion.history_table
  status_index           = module.ingestion.status_index
  role_arns              = module.security.role_arns
}

module "observability" {
  source = "./modules/observability"

  common             = local.common
  jobs_table         = module.ingestion.jobs_table
  status_index       = module.ingestion.status_index
  bucket             = module.ingestion.bucket
  incoming_prefix    = local.incoming
  role_arns          = module.security.role_arns
  agent_runtime_arn  = local.agent_runtime_arn
  agent_name         = local.agent_name
  monthly_budget_usd = var.monthly_budget_usd
}
