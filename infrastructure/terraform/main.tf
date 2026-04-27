terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 5.0" }
  }
  required_version = ">= 1.6.0"
}

provider "aws" {
  region = var.aws_region
}

variable "aws_region"     { default = "us-east-1" }
variable "portfolio_id"   { default = "default" }
variable "var_threshold"  { default = 50000 }

# ─── VPC ──────────────────────────────────────────────────────────────────────
data "aws_vpc" "default" { default = true }
data "aws_subnets" "default" {
  filter {
    name   = "vpc-id"
    values = [data.aws_vpc.default.id]
  }
}

# ─── DynamoDB ─────────────────────────────────────────────────────────────────
resource "aws_dynamodb_table" "risk_metrics" {
  name         = "risk-metrics"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "portfolio_id"
  range_key    = "sk"

  attribute {
    name = "portfolio_id"
    type = "S"
  }
  attribute {
    name = "sk"
    type = "S"
  }

  ttl {
    attribute_name = "ttl"
    enabled        = true
  }

  tags = { Project = "RiskDashboard" }
}

# ─── SNS Alert Topic ──────────────────────────────────────────────────────────
resource "aws_sns_topic" "risk_alerts" {
  name = "risk-alerts"
}

resource "aws_sns_topic_subscription" "email_alert" {
  topic_arn = aws_sns_topic.risk_alerts.arn
  protocol  = "email"
  endpoint  = "alerts@yourdomain.com"   # update before deploying
}

# ─── MSK (Managed Kafka) ──────────────────────────────────────────────────────
resource "aws_msk_cluster" "market_data" {
  cluster_name           = "market-data-cluster"
  kafka_version          = "3.5.1"
  number_of_broker_nodes = 2

  broker_node_group_info {
    instance_type   = "kafka.t3.small"
    client_subnets  = slice(data.aws_subnets.default.ids, 0, 2)
    storage_info {
      ebs_storage_info { volume_size = 20 }
    }
  }

  encryption_info {
    encryption_in_transit { client_broker = "TLS_PLAINTEXT" }
  }

  tags = { Project = "RiskDashboard" }
}

# ─── Lambda IAM Role ──────────────────────────────────────────────────────────
resource "aws_iam_role" "lambda_role" {
  name = "risk-processor-lambda-role"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action    = "sts:AssumeRole"
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy" "lambda_policy" {
  name = "risk-processor-policy"
  role = aws_iam_role.lambda_role.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "dynamodb:PutItem", "dynamodb:GetItem",
          "dynamodb:Query", "dynamodb:UpdateItem"
        ]
        Resource = aws_dynamodb_table.risk_metrics.arn
      },
      {
        Effect   = "Allow"
        Action   = ["sns:Publish"]
        Resource = aws_sns_topic.risk_alerts.arn
      },
      {
        Effect = "Allow"
        Action = [
          "kafka:DescribeCluster", "kafka:GetBootstrapBrokers",
          "kafka:ListTopics", "kafka:DescribeTopic"
        ]
        Resource = aws_msk_cluster.market_data.arn
      },
      {
        Effect = "Allow"
        Action = [
          "logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"
        ]
        Resource = "arn:aws:logs:*:*:*"
      },
      {
        Effect   = "Allow"
        Action   = ["xray:PutTraceSegments", "xray:PutTelemetryRecords"]
        Resource = "*"
      }
    ]
  })
}

# ─── Lambda Function ──────────────────────────────────────────────────────────
resource "aws_lambda_function" "risk_processor" {
  function_name = "risk-processor"
  role          = aws_iam_role.lambda_role.arn
  package_type  = "Image"
  image_uri     = "${aws_ecr_repository.risk_processor.repository_url}:latest"
  timeout       = 300
  memory_size   = 512

  environment {
    variables = {
      RISK_TABLE               = aws_dynamodb_table.risk_metrics.name
      SNS_TOPIC_ARN            = aws_sns_topic.risk_alerts.arn
      KAFKA_BOOTSTRAP_SERVERS  = aws_msk_cluster.market_data.bootstrap_brokers
      PORTFOLIO_ID             = var.portfolio_id
      VAR_THRESHOLD            = tostring(var.var_threshold)
      POWERTOOLS_SERVICE_NAME  = "risk-processor"
    }
  }

  tracing_config { mode = "Active" }
  tags = { Project = "RiskDashboard" }
}

resource "aws_lambda_event_source_mapping" "msk_trigger" {
  event_source_arn  = aws_msk_cluster.market_data.arn
  function_name     = aws_lambda_function.risk_processor.arn
  topics            = ["market-data"]
  starting_position = "LATEST"
  batch_size        = 100
}

# ─── ECR ──────────────────────────────────────────────────────────────────────
resource "aws_ecr_repository" "risk_processor" {
  name                 = "risk-processor"
  image_tag_mutability = "MUTABLE"
  image_scanning_configuration { scan_on_push = true }
}

# ─── Outputs ──────────────────────────────────────────────────────────────────
output "kafka_bootstrap_brokers" { value = aws_msk_cluster.market_data.bootstrap_brokers }
output "dynamodb_table_name"     { value = aws_dynamodb_table.risk_metrics.name }
output "lambda_function_name"    { value = aws_lambda_function.risk_processor.function_name }
output "sns_topic_arn"           { value = aws_sns_topic.risk_alerts.arn }
output "ecr_repository_url"      { value = aws_ecr_repository.risk_processor.repository_url }
