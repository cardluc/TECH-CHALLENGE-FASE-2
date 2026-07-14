# ---------------------------------------------------------------------------
# Athena - camada de consulta SQL sobre a Gold (serverless, paga por TB lido)
# ---------------------------------------------------------------------------
resource "aws_athena_workgroup" "analitico" {
  name = "${var.project}-analitico"

  configuration {
    result_configuration {
      output_location = "s3://${aws_s3_bucket.datalake.bucket}/athena-results/"
    }
    # FinOps: hard-limit de 1 GB varrido por consulta - protege contra
    # SELECT * acidental em tabelas grandes
    bytes_scanned_cutoff_per_query = 1073741824
    publish_cloudwatch_metrics_enabled = true
  }
}
