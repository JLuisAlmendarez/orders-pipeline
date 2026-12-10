# Alarma de gasto: avisa por correo al 50 % y al 80 % del tope, tanto del gasto real
# como del pronosticado para el mes. Solo avisa; no apaga nada.

locals {
  budget_alerts = {
    real_50         = { type = "ACTUAL", threshold = 50 }
    real_80         = { type = "ACTUAL", threshold = 80 }
    pronosticado_50 = { type = "FORECASTED", threshold = 50 }
    pronosticado_80 = { type = "FORECASTED", threshold = 80 }
  }
}

resource "aws_budgets_budget" "monthly" {
  name         = "${var.project}-mensual"
  budget_type  = "COST"
  limit_amount = tostring(var.budget_limit_usd)
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  dynamic "notification" {
    for_each = local.budget_alerts
    content {
      comparison_operator        = "GREATER_THAN"
      notification_type          = notification.value.type
      threshold                  = notification.value.threshold
      threshold_type             = "PERCENTAGE"
      subscriber_email_addresses = [var.budget_email]
    }
  }
}
