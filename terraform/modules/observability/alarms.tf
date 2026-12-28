locals {
  app      = "AgenticObservabilityLab"
  lambdas  = ["ingestion", "dispatcher", "processor", "reconciler"]
  function = { for name in local.lambdas : name => { FunctionName = "${local.prefix}-${name}" } }
  service = {
    for name in local.lambdas : name => { environment = var.common.environment, service = "${local.prefix}-${name}" }
  }

  # Alarms on one metric. Defaults: Sum over 5 minutes, at least 1, one period, silence is healthy.
  simple = merge(
    {
      for name in ["ingestion", "events", "processing"] : "${name}-dlq-not-empty" => {
        text       = "The ${name} dead-letter queue holds a message that needs a person."
        namespace  = "AWS/SQS", metric = "ApproximateNumberOfMessagesVisible", stat = "Maximum", period = 60
        dimensions = { QueueName = "${local.prefix}-${name}-dlq" }
      }
    },
    {
      # A normal retry waits 720 seconds, so the processing limit must be higher.
      for name, seconds in { ingestion = 300, processing = 1800 } : "${name}-queue-age" => {
        text                           = "The oldest message on the ${name} queue has waited too long."
        namespace                      = "AWS/SQS", metric = "ApproximateAgeOfOldestMessage", stat = "Maximum", threshold = seconds
        dimensions                     = { QueueName = "${local.prefix}-${name}" }
      }
    },
    {
      for name in local.lambdas : "${name}-errors" => {
        text      = "The ${name} function crashed, timed out or raised an error."
        namespace = "AWS/Lambda", metric = "Errors", dimensions = local.function[name]
      }
    },
    {
      for name in local.lambdas : "${name}-throttles" => {
        text      = "Lambda refused to start the ${name} function."
        namespace = "AWS/Lambda", metric = "Throttles", dimensions = local.function[name]
      }
    },
    {
      agent-failures = {
        text   = "An agent call failed or its answer was refused. SQS retries it."
        metric = "AgentFailures", dimensions = local.service["processor"]
      }
      agent-latency = {
        text       = "The agent is slow (p95)."
        metric     = "AgentInvocationLatency", stat = "p95", threshold = 30000
        dimensions = local.service["processor"]
      }
      stale-jobs = {
        text   = "Jobs stayed stale for two checks, so automatic recovery is not keeping up."
        metric = "StaleJobs", stat = "Maximum", periods = 2, dimensions = local.service["reconciler"]
      }
      publish-failures = {
        text   = "Sending jobs to SQS keeps failing. One failure is retried without an alarm."
        metric = "PublishFailures", periods = 3, dimensions = local.service["dispatcher"]
      }
      missing-ingestions = {
        text   = "An uploaded claim never became a job."
        metric = "MissingIngestions", stat = "Maximum", dimensions = local.service["reconciler"]
      }
      end-to-end-latency = {
        text       = "Claims take too long from upload to result (p95)."
        metric     = "EndToEndLatency", stat = "p95", threshold = 900000
        dimensions = local.service["processor"]
      }
    },
  )

  table = { TableName = var.jobs_table }
  index = merge(local.table, { GlobalSecondaryIndexName = var.status_index })

  # Alarms on a calculation over several metrics.
  expression = merge(
    {
      for name in ["dispatcher", "reconciler"] : "${name}-not-running" => {
        text = "The ${name} should run every five minutes and has not."
        # FILL turns silence into zeros. Missing data alone reacts much later.
        expression = "FILL(runs, 0)", label = "Runs", periods = 3
        operator   = "LessThanThreshold", missing = "breaching", namespace = "AWS/Lambda"
        metrics    = { runs = { metric = "Invocations", dimensions = local.function[name] } }
      }
    },
    {
      jobs-failed = {
        text       = "A job ended FAILED. It will not retry; replay it once the cause is fixed."
        expression = "FILL(jobsFailed0, 0) + FILL(jobsFailed1, 0)", label = "Failed jobs"
        namespace  = local.app
        metrics = {
          jobsFailed0 = { metric = "JobsFailed", dimensions = local.service["processor"] }
          jobsFailed1 = { metric = "JobsFailed", dimensions = local.service["dispatcher"] }
        }
      }
      dynamodb-throttles = {
        text       = "DynamoDB throttled the jobs table or its index."
        expression = "FILL(tableReads, 0) + FILL(tableWrites, 0) + FILL(indexReads, 0) + FILL(indexWrites, 0)"
        label      = "Throttled requests", namespace = "AWS/DynamoDB"
        metrics = {
          tableReads  = { metric = "ReadThrottleEvents", dimensions = local.table }
          tableWrites = { metric = "WriteThrottleEvents", dimensions = local.table }
          indexReads  = { metric = "ReadThrottleEvents", dimensions = local.index }
          indexWrites = { metric = "WriteThrottleEvents", dimensions = local.index }
        }
      }
    },
  )
}

resource "aws_cloudwatch_metric_alarm" "simple" {
  for_each = local.simple

  alarm_name          = "${local.prefix}-${each.key}"
  alarm_description   = "${each.value.text} See docs/runbook.md#${each.key}"
  namespace           = try(each.value.namespace, local.app)
  metric_name         = each.value.metric
  dimensions          = each.value.dimensions
  statistic           = startswith(try(each.value.stat, "Sum"), "p") ? null : try(each.value.stat, "Sum")
  extended_statistic  = startswith(try(each.value.stat, "Sum"), "p") ? each.value.stat : null
  period              = try(each.value.period, 300)
  evaluation_periods  = try(each.value.periods, 1)
  datapoints_to_alarm = try(each.value.periods, 1)
  comparison_operator = "GreaterThanOrEqualToThreshold"
  threshold           = try(each.value.threshold, 1)
  treat_missing_data  = "notBreaching"
  alarm_actions       = [local.topic_arn]
  ok_actions          = [local.topic_arn]
}

resource "aws_cloudwatch_metric_alarm" "expression" {
  for_each = local.expression

  alarm_name          = "${local.prefix}-${each.key}"
  alarm_description   = "${each.value.text} See docs/runbook.md#${each.key}"
  evaluation_periods  = try(each.value.periods, 1)
  datapoints_to_alarm = try(each.value.periods, 1)
  comparison_operator = try(each.value.operator, "GreaterThanOrEqualToThreshold")
  threshold           = 1
  treat_missing_data  = try(each.value.missing, "notBreaching")
  alarm_actions       = [local.topic_arn]
  ok_actions          = [local.topic_arn]

  metric_query {
    id          = "result"
    expression  = each.value.expression
    label       = each.value.label
    return_data = true
  }

  dynamic "metric_query" {
    for_each = each.value.metrics
    content {
      id = metric_query.key
      metric {
        namespace   = each.value.namespace
        metric_name = metric_query.value.metric
        dimensions  = metric_query.value.dimensions
        period      = 300
        stat        = "Sum"
      }
    }
  }
}
