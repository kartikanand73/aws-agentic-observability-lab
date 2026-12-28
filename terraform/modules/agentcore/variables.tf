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

variable "agent_name" { type = string }
variable "claim_review_threshold" { type = string }
variable "role_arn" { type = string }
variable "package_dir" { type = string }
variable "force_destroy" { type = bool }
