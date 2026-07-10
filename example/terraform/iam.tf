data "aws_iam_policy_document" "function_assume_role" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["lambda.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "function" {
  name               = var.function_role_name
  assume_role_policy = data.aws_iam_policy_document.function_assume_role.json
}

resource "aws_iam_role_policy_attachment" "function_basic_execution" {
  role       = aws_iam_role.function.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}

data "aws_iam_policy_document" "function" {
  statement {
    sid    = "MicrovmLifecycle"
    effect = "Allow"
    actions = [
      "lambda:GetMicrovmImage",
      "lambda:ListMicrovmImages",
      "lambda:RunMicrovm",
      "lambda:GetMicrovm",
      "lambda:CreateMicrovmAuthToken",
      "lambda:SuspendMicrovm",
      "lambda:TerminateMicrovm",
      "lambda:ListMicrovms",
      "lambda:ResumeMicrovm",
      "lambda:PassNetworkConnector",
    ]
    resources = ["*"]
  }

  statement {
    sid    = "ProbeSchedules"
    effect = "Allow"
    actions = [
      "scheduler:CreateSchedule",
      "scheduler:GetSchedule",
      "scheduler:UpdateSchedule",
      "scheduler:DeleteSchedule",
    ]
    resources = [local.schedule_arn_pattern]
  }

  statement {
    sid    = "ProbeScheduleGroup"
    effect = "Allow"
    actions = [
      "scheduler:GetScheduleGroup",
      "scheduler:CreateScheduleGroup",
    ]
    resources = [local.scheduler_group_arn]
  }

  statement {
    sid    = "Store"
    effect = "Allow"
    actions = [
      "dynamodb:GetItem",
      "dynamodb:PutItem",
      "dynamodb:UpdateItem",
      "dynamodb:DeleteItem",
      "dynamodb:Query",
      "dynamodb:DescribeTable",
      "dynamodb:CreateTable",
      "dynamodb:DescribeTimeToLive",
      "dynamodb:UpdateTimeToLive",
    ]
    resources = [
      local.dynamodb_table_arn,
      "${local.dynamodb_table_arn}/*",
    ]
  }

  statement {
    sid       = "PassSchedulerRole"
    effect    = "Allow"
    actions   = ["iam:PassRole"]
    resources = [aws_iam_role.scheduler.arn]
  }
}

resource "aws_iam_role_policy" "function" {
  name   = var.function_role_name
  role   = aws_iam_role.function.id
  policy = data.aws_iam_policy_document.function.json
}

data "aws_iam_policy_document" "scheduler_assume_role" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["scheduler.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "scheduler" {
  name               = var.scheduler_role_name
  assume_role_policy = data.aws_iam_policy_document.scheduler_assume_role.json
}

data "aws_iam_policy_document" "scheduler" {
  statement {
    sid       = "InvokeLamvmgrFunction"
    effect    = "Allow"
    actions   = ["lambda:InvokeFunction"]
    resources = [local.function_arn]
  }
}

resource "aws_iam_role_policy" "scheduler" {
  name   = var.scheduler_role_name
  role   = aws_iam_role.scheduler.id
  policy = data.aws_iam_policy_document.scheduler.json
}
