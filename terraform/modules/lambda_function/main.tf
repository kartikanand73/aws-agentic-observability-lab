variable "common" {
  description = "Names and settings that every module shares. See locals in the root module."
  type = object({
    prefix             = string
    environment        = string
    account            = string
    region             = string
    log_retention_days = number
    package_path       = string
    package_hash       = string
    otel_functions     = set(string)
  })
}

variable "suffix" { type = string }
variable "description" { type = string }
variable "handler" { type = string }
variable "role_arn" { type = string }
variable "timeout" { type = number }
variable "variables" { type = map(string) }

locals {
  name = "${var.common.prefix}-${var.suffix}"
  otel = contains(var.common.otel_functions, var.suffix)

  powertools = "arn:aws:lambda:${var.common.region}:017000801446:layer:AWSLambdaPowertoolsPythonV3-python312-arm64:46"
  adot       = "arn:aws:lambda:${var.common.region}:615299751070:layer:AWSOpenTelemetryDistroPython:35"

  tracing = local.otel ? {
    TRACING_BACKEND         = "otel"
    AWS_LAMBDA_EXEC_WRAPPER = "/opt/otel-instrument"
    # Fast start silently drops links between traces, which these two functions need.
    OTEL_AWS_LAMBDA_FAST_START           = contains(["dispatcher", "processor"], var.suffix) ? "false" : "true"
    OTEL_AWS_APPLICATION_SIGNALS_ENABLED = "false"
    OTEL_PYTHON_DISTRO                   = "aws_distro"
    OTEL_PYTHON_CONFIGURATOR             = "aws_configurator"
    AWS_REDACT_SPAN_ATTRIBUTES           = "aws.auth.account.access_key"
  } : { TRACING_BACKEND = "xray" }
}

resource "aws_cloudwatch_log_group" "this" {
  name              = "/aws/lambda/${local.name}"
  retention_in_days = var.common.log_retention_days
}

resource "aws_lambda_function" "this" {
  function_name    = local.name
  description      = var.description
  runtime          = "python3.12"
  architectures    = ["arm64"]
  handler          = var.handler
  filename         = var.common.package_path
  source_code_hash = var.common.package_hash
  layers           = local.otel ? [local.adot, local.powertools] : [local.powertools]
  role             = var.role_arn
  timeout          = var.timeout
  memory_size      = 512

  logging_config {
    log_group             = aws_cloudwatch_log_group.this.name
    log_format            = "JSON"
    application_log_level = "INFO"
    system_log_level      = "INFO"
  }

  tracing_config {
    mode = "Active"
  }

  environment {
    variables = merge(var.variables, local.tracing, {
      ENVIRONMENT                  = var.common.environment
      POWERTOOLS_SERVICE_NAME      = local.name
      POWERTOOLS_METRICS_NAMESPACE = "AgenticObservabilityLab"
      # Payloads and responses must never reach traces or logs.
      POWERTOOLS_TRACER_CAPTURE_RESPONSE = "false"
      POWERTOOLS_TRACER_CAPTURE_ERROR    = "false"
      POWERTOOLS_LOGGER_LOG_EVENT        = "false"
    })
  }
}

output "name" { value = aws_lambda_function.this.function_name }
output "arn" { value = aws_lambda_function.this.arn }
output "log_group" { value = aws_cloudwatch_log_group.this.name }
