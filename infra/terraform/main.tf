terraform {
  required_version = ">= 1.5"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.region

  # As três linhas abaixo permitem rodar `terraform plan` (simulação)
  # sem uma conta AWS real. Para um deploy de verdade, basta removê-las
  # e ter credenciais configuradas (aws configure).
  skip_credentials_validation = true
  skip_requesting_account_id  = true
  skip_metadata_api_check     = true

  default_tags {
    tags = {
      Projeto    = var.project
      Gerenciado = "terraform"
      CentroCusto = "educacao-dados"   # tag de alocação de custos (FinOps)
    }
  }
}
