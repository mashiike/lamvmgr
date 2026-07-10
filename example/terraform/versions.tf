terraform {
  required_version = ">= 1.9.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }

  # bucket/key are supplied at `terraform init` time via -backend-config
  # (see Taskfile.yaml's init task, which parses them out of TFSTATE_URL).
  backend "s3" {}
}

provider "aws" {
  region = var.region
}
