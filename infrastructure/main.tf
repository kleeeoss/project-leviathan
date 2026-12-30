# Leviathan V2 Terraform IaC — AWS SQS Task Queue, Dead-Letter Queue (RedrivePolicy), and Response Queue
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "mock_key"
  secret_key                  = "mock_secret"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true

  endpoints {
    sqs = "http://localhost:4566"
  }
}

resource "aws_sqs_queue" "task_dlq" {
  name                      = "leviathan-prod-task-dlq"
  message_retention_seconds = 1209600 # 14 days for post-mortem inspection & redrive
}

resource "aws_sqs_queue" "task_queue" {
  name                       = "leviathan-prod-task-queue"
  visibility_timeout_seconds = 20
  message_retention_seconds  = 86400

  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.task_dlq.arn
    maxReceiveCount     = 3
  })
}

resource "aws_sqs_queue" "response_queue" {
  name                       = "leviathan-prod-response-queue"
  visibility_timeout_seconds = 20
  message_retention_seconds  = 86400
}

output "task_queue_url" {
  value = aws_sqs_queue.task_queue.url
}

output "task_dlq_url" {
  value = aws_sqs_queue.task_dlq.url
}

output "response_queue_url" {
  value = aws_sqs_queue.response_queue.url
}
