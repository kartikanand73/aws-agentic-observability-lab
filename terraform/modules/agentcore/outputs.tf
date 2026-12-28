output "runtime_arn" { value = aws_bedrockagentcore_agent_runtime.this.agent_runtime_arn }
output "log_group" { value = aws_cloudwatch_log_group.agent.name }
