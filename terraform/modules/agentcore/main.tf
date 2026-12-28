# scripts.build_agent creates the package folder. CDK uses the same one.
data "archive_file" "agent" {
  type             = "zip"
  source_dir       = var.package_dir
  output_path      = "${var.package_dir}/../terraform/agent.zip"
  output_file_mode = "0755" # the launcher must be executable, also when built on Windows
  excludes         = ["**/__pycache__/**", "**/*.pyc"]
}

# CDK keeps packages in the shared bootstrap bucket. Terraform has none, so the lab brings its own.
resource "aws_s3_bucket" "artifacts" {
  bucket        = "${var.common.prefix}-artifacts-${var.common.account}-${var.common.region}"
  force_destroy = var.force_destroy
}

resource "aws_s3_bucket_public_access_block" "artifacts" {
  bucket                  = aws_s3_bucket.artifacts.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "artifacts" {
  bucket = aws_s3_bucket.artifacts.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_object" "agent" {
  bucket      = aws_s3_bucket.artifacts.id
  key         = "agent/${data.archive_file.agent.output_sha256}.zip"
  source      = data.archive_file.agent.output_path
  source_hash = data.archive_file.agent.output_base64sha256
}

resource "aws_bedrockagentcore_agent_runtime" "this" {
  agent_runtime_name = var.agent_name
  description        = "Summarizes synthetic claims and flags what a person should check"
  role_arn           = var.role_arn

  agent_runtime_artifact {
    code_configuration {
      entry_point = ["opentelemetry-instrument", "serve.py"]
      runtime     = "PYTHON_3_12"
      code {
        s3 {
          bucket = aws_s3_object.agent.bucket
          prefix = aws_s3_object.agent.key
        }
      }
    }
  }

  network_configuration {
    network_mode = "PUBLIC"
  }

  lifecycle_configuration {
    idle_runtime_session_timeout = 60
    max_lifetime                 = 900
  }

  environment_variables = {
    ENVIRONMENT                        = var.common.environment
    MODEL_ID                           = "us.amazon.nova-2-lite-v1:0"
    CLAIM_REVIEW_THRESHOLD             = var.claim_review_threshold
    POWERTOOLS_SERVICE_NAME            = "${var.common.prefix}-claim-agent"
    POWERTOOLS_METRICS_NAMESPACE       = "AgenticObservabilityLab"
    UNIFIED_TRACES_DESTINATION_ENABLED = "false"
    # Prompts, tool data and answers must never reach traces.
    OTEL_SEMCONV_STABILITY_OPT_IN                      = "gen_ai_unredacted_attributes="
    OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT = "false"
    OTEL_METRICS_EXPORTER                              = "none"
    AWS_REDACT_SPAN_ATTRIBUTES                         = "aws.auth.account.access_key"
  }
}

# AgentCore would create this group itself, keep it forever, and leave it behind on destroy.
resource "aws_cloudwatch_log_group" "agent" {
  name              = "/aws/bedrock-agentcore/runtimes/${aws_bedrockagentcore_agent_runtime.this.agent_runtime_id}-DEFAULT"
  retention_in_days = var.common.log_retention_days
}
