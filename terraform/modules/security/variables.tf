variable "prefix" { type = string }
variable "account" { type = string }
variable "region" { type = string }
variable "arns" { type = map(string) }
variable "incoming_prefix" { type = string }
variable "agent_name" { type = string }
variable "uses_agent" { type = bool }
variable "agent_runtime_arn" { type = string }
