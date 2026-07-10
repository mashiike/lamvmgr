data "aws_caller_identity" "current" {}

locals {
  account_id           = data.aws_caller_identity.current.account_id
  function_arn         = "arn:aws:lambda:${var.region}:${local.account_id}:function:${var.function_name}"
  dynamodb_table_arn   = "arn:aws:dynamodb:${var.region}:${local.account_id}:table/${var.dynamodb_table_name}"
  scheduler_group_arn  = "arn:aws:scheduler:${var.region}:${local.account_id}:schedule-group/${var.scheduler_group_name}"
  schedule_arn_pattern = "arn:aws:scheduler:${var.region}:${local.account_id}:schedule/${var.scheduler_group_name}/*"
}
