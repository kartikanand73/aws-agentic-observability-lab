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

variable "role_arn" { type = string }
variable "bucket_name" { type = string }
variable "incoming_prefix" { type = string }
variable "force_destroy" { type = bool }
