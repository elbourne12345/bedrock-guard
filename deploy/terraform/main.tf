terraform {
  required_version = ">= 1.5.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 5.0"
    }
  }
}

variable "name" {
  type        = string
  default     = "bedrock-guard"
  description = "Name prefix for ECS/DynamoDB resources."
}

variable "use_aws_marketplace_ecr" {
  type        = bool
  default     = true
  description = "Pull the CVE-scanned AWS Marketplace ECR image (requires 1-click $0.00 Marketplace subscription)."
}

variable "marketplace_ecr_image_uri" {
  type        = string
  default     = "709825985650.dkr.ecr.us-east-1.amazonaws.com/bedrock-guard/bedrock-guard:1.0.0"
  description = "Official AWS Marketplace ECR container URI."
}

variable "oss_image_uri" {
  type        = string
  default     = "ghcr.io/elbourne12345/bedrock-guard:1.0.0"
  description = "Fallback public GHCR image URI."
}

variable "hourly_budget_usd" {
  type    = string
  default = "25.00"
}

variable "daily_budget_usd" {
  type    = string
  default = "200.00"
}

locals {
  resolved_image = var.use_aws_marketplace_ecr ? var.marketplace_ecr_image_uri : var.oss_image_uri
}

resource "aws_dynamodb_table" "ledger" {
  name         = "${var.name}-ledger"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "pk"

  attribute {
    name = "pk"
    type = "S"
  }

  ttl {
    attribute_name = "ttl"
    enabled        = true
  }

  server_side_encryption {
    enabled = true
  }
}

output "resolved_container_image" {
  value       = local.resolved_image
  description = "Container image URI selected for ECS/EKS task definitions."
}

output "ledger_table_name" {
  value       = aws_dynamodb_table.ledger.name
  description = "DynamoDB table name to pass to BG_DYNAMODB_TABLE."
}

output "ledger_required_iam_actions" {
  value = [
    "dynamodb:PutItem",
    "dynamodb:UpdateItem",
    "dynamodb:GetItem",
    "dynamodb:ConditionCheckItem",
  ]
  description = "Table-scoped DynamoDB IAM actions required on aws_dynamodb_table.ledger.arn for TransactWriteItems deduplication."
}
