# ---------------------------------------------------------------------------
# Ingestão streaming - Kinesis Data Stream em modo ON-DEMAND (FinOps:
# paga por uso; sem shards provisionados ociosos para volume baixo/irregular)
# ---------------------------------------------------------------------------
resource "aws_kinesis_stream" "eventos" {
  name             = "${var.project}-eventos"
  retention_period = 24

  stream_mode_details {
    stream_mode = "ON_DEMAND"
  }
}
