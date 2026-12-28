# Lambda, Scheduler and AgentCore check permissions when they are created, so each ARN waits for its policy.
output "role_arns" {
  value = merge(
    { for name in keys(local.functions) : name => "${local.role_arn}-${name}-role" },
    { for name, s in local.schedulers : "${name}_schedule" => "${local.role_arn}-${s.role}-role" },
  )
  depends_on = [
    aws_iam_role_policy.function, aws_iam_role_policy.invoke_agent, aws_iam_role_policy.scheduler
  ]
}

output "agent_role_arn" {
  value      = "${local.role_arn}-claim-agent-role"
  depends_on = [aws_iam_role_policy.agent]
}
