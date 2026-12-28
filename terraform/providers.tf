provider "aws" {
  region = var.region

  # A plan for a new environment needs no AWS account. CI uses this to check the configuration.
  access_key                  = var.offline ? "offline" : null
  secret_key                  = var.offline ? "offline" : null
  skip_credentials_validation = var.offline
  skip_requesting_account_id  = var.offline
  skip_metadata_api_check     = var.offline

  default_tags {
    tags = {
      project     = "aws-agentic-observability-lab"
      environment = var.environment
      managed-by  = "terraform"
    }
  }
}
