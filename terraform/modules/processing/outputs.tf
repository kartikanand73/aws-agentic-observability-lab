output "queue_url" { value = aws_sqs_queue.this["processing"].url }
output "dlq_url" { value = aws_sqs_queue.this["processing-dlq"].url }
output "dispatcher_name" { value = module.dispatcher.name }
output "processor_name" { value = module.processor.name }
output "schedule_name" { value = aws_scheduler_schedule.dispatch.name }
