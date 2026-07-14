# ---------------------------------------------------------------------------
# Observabilidade: alarmes CloudWatch -> SNS (e-mail)
# ---------------------------------------------------------------------------
resource "aws_sns_topic" "alertas" {
  name = "${var.project}-alertas"
}

resource "aws_sns_topic_subscription" "email" {
  topic_arn = aws_sns_topic.alertas.arn
  protocol  = "email"
  endpoint  = var.email_alertas
}

# Falha de ingestão streaming (erros da Lambda)
resource "aws_cloudwatch_metric_alarm" "lambda_erros" {
  alarm_name          = "${var.project}-lambda-erros"
  namespace           = "AWS/Lambda"
  metric_name         = "Errors"
  dimensions          = { FunctionName = aws_lambda_function.stream_processor.function_name }
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  alarm_actions       = [aws_sns_topic.alertas.arn]
  alarm_description   = "Falhas no consumo de eventos de alfabetização"
}

# Latência do pipeline streaming: eventos parados no stream
resource "aws_cloudwatch_metric_alarm" "iterator_age" {
  alarm_name          = "${var.project}-latencia-stream"
  namespace           = "AWS/Lambda"
  metric_name         = "IteratorAge"
  dimensions          = { FunctionName = aws_lambda_function.stream_processor.function_name }
  statistic           = "Maximum"
  period              = 300
  evaluation_periods  = 2
  threshold           = 600000   # 10 minutos em ms
  comparison_operator = "GreaterThanThreshold"
  alarm_actions       = [aws_sns_topic.alertas.arn]
  alarm_description   = "Eventos acumulando sem processamento (latência alta)"
}

# Falha dos jobs batch (métrica do Glue via EventBridge)
resource "aws_cloudwatch_event_rule" "glue_falha" {
  name = "${var.project}-glue-falha"
  event_pattern = jsonencode({
    source      = ["aws.glue"]
    detail-type = ["Glue Job State Change"]
    detail      = { state = ["FAILED", "TIMEOUT"] }
  })
}

resource "aws_cloudwatch_event_target" "glue_falha_sns" {
  rule = aws_cloudwatch_event_rule.glue_falha.name
  arn  = aws_sns_topic.alertas.arn
}
