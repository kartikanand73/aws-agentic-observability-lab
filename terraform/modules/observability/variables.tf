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

variable "jobs_table" { type = string }
variable "status_index" { type = string }
variable "bucket" { type = string }
variable "incoming_prefix" { type = string }
variable "role_arns" { type = map(string) }
variable "agent_runtime_arn" { type = string }
variable "agent_name" { type = string }
variable "monthly_budget_usd" { type = number }
