terraform {
  required_version = ">= 1.5.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

variable "aws_region" {
  type    = string
  default = "us-east-1"
}

variable "project" {
  type    = string
  default = "insurance-claims-lakehouse"
}

resource "aws_s3_bucket" "raw" {
  bucket = "${var.project}-raw"
}

resource "aws_s3_bucket" "curated" {
  bucket = "${var.project}-curated"
}

resource "aws_glue_catalog_database" "db" {
  name = "insurance_claims_db"
}

resource "aws_iam_role" "glue" {
  name = "${var.project}-glue-role"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "glue.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

resource "aws_glue_job" "curate_claims" {
  name     = "${var.project}-curate-claims"
  role_arn = aws_iam_role.glue.arn
  command {
    name            = "glueetl"
    python_version  = "3"
    script_location = "s3://${aws_s3_bucket.curated.bucket}/scripts/curate_claims_glue.py"
  }
  glue_version      = "4.0"
  number_of_workers = 2
  worker_type       = "G.1X"
  default_arguments = {
    "--RAW_BUCKET"     = aws_s3_bucket.raw.bucket
    "--CURATED_BUCKET" = aws_s3_bucket.curated.bucket
    "--job-language"   = "python"
  }
}

resource "aws_iam_role" "lambda" {
  name = "${var.project}-lambda-role"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_lambda_function" "orchestrator" {
  function_name = "${var.project}-orchestrator"
  role          = aws_iam_role.lambda.arn
  handler       = "orchestrator.handler"
  runtime       = "python3.11"
  filename      = "${path.module}/../../build/lambda.zip"
  timeout       = 300
  environment {
    variables = {
      RAW_BUCKET     = aws_s3_bucket.raw.bucket
      CURATED_BUCKET = aws_s3_bucket.curated.bucket
      GLUE_JOB_NAME  = aws_glue_job.curate_claims.name
    }
  }
}

resource "aws_cloudwatch_event_rule" "nightly" {
  name                = "${var.project}-nightly"
  schedule_expression = "cron(0 6 * * ? *)"
}

resource "aws_cloudwatch_event_target" "nightly_lambda" {
  rule      = aws_cloudwatch_event_rule.nightly.name
  target_id = "lakehouse"
  arn       = aws_lambda_function.orchestrator.arn
}

resource "aws_lambda_permission" "allow_events" {
  statement_id  = "AllowExecutionFromEvents"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.orchestrator.function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.nightly.arn
}

output "raw_bucket" {
  value = aws_s3_bucket.raw.bucket
}

output "curated_bucket" {
  value = aws_s3_bucket.curated.bucket
}

output "glue_database" {
  value = aws_glue_catalog_database.db.name
}
