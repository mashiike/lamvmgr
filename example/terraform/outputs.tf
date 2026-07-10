output "function_role_arn" {
  description = "ARN of the IAM role lamvmgr's Lambda function assumes. Must match example/lamvmgr/function.jsonnet's Role field."
  value       = aws_iam_role.function.arn
}

output "scheduler_role_arn" {
  description = "ARN of the IAM role EventBridge Scheduler assumes. Must match example/lamvmgr/function.jsonnet's LAMVMGR_SCHEDULER_ROLE_ARN environment variable."
  value       = aws_iam_role.scheduler.arn
}
