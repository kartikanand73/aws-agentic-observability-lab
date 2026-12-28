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

variable "worker" {
  type = object({
    timeout            = number
    processing_lease   = number
    queued_lease       = number
    batch_size         = number
    max_jobs_per_run   = number
    visibility_timeout = number
  })
}
variable "analyzer" { type = string }
variable "claim_review_threshold" { type = string }
variable "agent_runtime_arn" { type = string }
variable "jobs_table" { type = string }
variable "history_table" { type = string }
variable "status_index" { type = string }
variable "role_arns" { type = map(string) }
