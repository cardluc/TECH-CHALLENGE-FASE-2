# ---------------------------------------------------------------------------
# FinOps: orçamento mensal com alertas em 80% (previsto) e 100% (real)
# ---------------------------------------------------------------------------
resource "aws_budgets_budget" "mensal" {
  name         = "${var.project}-mensal"
  budget_type  = "COST"
  limit_amount = tostring(var.budget_mensal_usd)
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  cost_filter {
    name   = "TagKeyValue"
    values = [format("user:Projeto$%s", var.project)]
  }

  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 80
    threshold_type             = "PERCENTAGE"
    notification_type          = "FORECASTED"
    subscriber_email_addresses = [var.email_alertas]
  }

  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 100
    threshold_type             = "PERCENTAGE"
    notification_type          = "ACTUAL"
    subscriber_email_addresses = [var.email_alertas]
  }
}
