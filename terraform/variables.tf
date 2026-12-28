variable "environment" {
  description = "Part of every resource name. Must differ from any environment that CDK manages."
  type        = string
  default     = "tf"

  validation {
    condition     = can(regex("^[a-z][a-z0-9]{1,9}$", var.environment))
    error_message = "Use 2 to 10 lowercase letters or digits, starting with a letter."
  }
}

variable "region" {
  description = "The layers and the model permissions are for this region only."
  type        = string
  default     = "us-east-1"

  validation {
    condition     = var.region == "us-east-1"
    error_message = "This lab supports us-east-1 only."
  }
}

variable "log_retention_days" {
  type    = number
  default = 14

  validation {
    condition     = contains([1, 3, 5, 7, 14, 30, 60, 90, 120, 150, 180, 365], var.log_retention_days)
    error_message = "CloudWatch Logs accepts only 1, 3, 5, 7, 14, 30, 60, 90, 120, 150, 180 or 365."
  }
}

variable "analyzer" {
  description = "Who analyzes claims: deterministic (plain arithmetic) or agentcore (the agent)."
  type        = string
  default     = "agentcore"

  validation {
    condition     = contains(["deterministic", "agentcore"], var.analyzer)
    error_message = "Use deterministic or agentcore."
  }
}

variable "claim_review_threshold" {
  description = "Fictional limit in dollars. Claims above it are flagged for a person."
  type        = string
  default     = "5000.00"
}

variable "otel_functions" {
  description = "Functions that use OpenTelemetry. The rest use the X-Ray SDK."
  type        = set(string)
  default     = ["ingestion", "dispatcher", "processor", "reconciler"]
}

variable "monthly_budget_usd" {
  description = "Sends alerts only. AWS keeps running, and charging, above this amount."
  type        = number
  default     = 10
}

variable "force_destroy" {
  description = "Let destroy delete the buckets with every object version in them."
  type        = bool
  default     = true
}

variable "offline" {
  description = "Plan without AWS access. For checks only; apply fails."
  type        = bool
  default     = false
}
