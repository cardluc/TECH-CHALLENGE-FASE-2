variable "project" {
  description = "Nome do projeto (prefixo de recursos)"
  type        = string
  default     = "alfabetizacao-pipeline"
}

variable "region" {
  description = "Região AWS"
  type        = string
  default     = "us-east-1"
}

variable "budget_mensal_usd" {
  description = "Orçamento mensal (FinOps) com alerta em 80%"
  type        = number
  default     = 50
}

variable "email_alertas" {
  description = "E-mail para alertas de monitoramento e budget"
  type        = string
}
