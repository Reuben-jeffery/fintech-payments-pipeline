terraform {
  required_version = ">= 1.5"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

variable "endpoint" {
  description = "Floci address"
  type        = string
  default     = "http://localhost:4566"
}

# Fake keys and a local address, so this can never touch a real AWS account
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  s3_use_path_style           = true
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true

  endpoints {
    s3   = var.endpoint
    glue = var.endpoint
    sts  = var.endpoint
  }
}

# One bucket for each stage of the data
resource "aws_s3_bucket" "stage" {
  for_each = toset(["raw", "clean", "lake"])
  bucket   = "fintech-payments-${each.key}"
}

# The Glue database that lists the Iceberg tables
resource "aws_glue_catalog_database" "fintech" {
  name         = "fintech"
  catalog_id   = "000000000000"
  location_uri = "s3://${aws_s3_bucket.stage["lake"].bucket}/fintech"
}

output "buckets" {
  value = [for bucket in aws_s3_bucket.stage : bucket.bucket]
}