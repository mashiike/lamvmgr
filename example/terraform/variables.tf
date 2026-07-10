variable "region" {
  description = "AWS region to deploy into. Must match the region used for example/microvm and example/lamvmgr."
  type        = string
  default     = "ap-northeast-1"
}

variable "function_name" {
  description = "Lambda function name. Must match FunctionName in example/lamvmgr/function.jsonnet."
  type        = string
  default     = "lamvmgr-example"
}

variable "function_role_name" {
  description = "IAM role name lamvmgr's Lambda function assumes. Must match the role name embedded in example/lamvmgr/function.jsonnet's Role field."
  type        = string
  default     = "lamvmgr-example-function"
}

variable "scheduler_role_name" {
  description = "IAM role name EventBridge Scheduler assumes to invoke lamvmgr's Lambda function. Must match the role name embedded in example/lamvmgr/function.jsonnet's LAMVMGR_SCHEDULER_ROLE_ARN environment variable."
  type        = string
  default     = "lamvmgr-example-scheduler"
}

variable "scheduler_group_name" {
  description = "EventBridge Scheduler schedule group lamvmgr creates probe schedules in. Must match LAMVMGR_SCHEDULER_GROUP_NAME (defaults to \"lamvmgr\" if unset). lamvmgr creates the group itself at startup on Lambda runtime (--auto-ensure); this only scopes IAM permissions."
  type        = string
  default     = "lamvmgr"
}

variable "dynamodb_table_name" {
  description = "DynamoDB table lamvmgr reads/writes its own records (idle tracking, pool-reuse claims) to. Must match LAMVMGR_DYNAMODB_TABLE (defaults to \"lamvmgr\" if unset). lamvmgr creates the table itself at startup (--auto-ensure); this only scopes IAM permissions."
  type        = string
  default     = "lamvmgr"
}
