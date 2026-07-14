# ---------------------------------------------------------------------------
# Data Lake (Arquitetura Medalhão) - um bucket, três prefixos
# ---------------------------------------------------------------------------
resource "aws_s3_bucket" "datalake" {
  bucket = "${var.project}-datalake"
}

resource "aws_s3_bucket_public_access_block" "datalake" {
  bucket                  = aws_s3_bucket.datalake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_versioning" "datalake" {
  bucket = aws_s3_bucket.datalake.id
  versioning_configuration { status = "Enabled" }
}

# FinOps: transição automática de classes de armazenamento.
# Bronze é acessada raramente após o processamento -> IA em 30d, Glacier em 90d.
resource "aws_s3_bucket_lifecycle_configuration" "datalake" {
  bucket = aws_s3_bucket.datalake.id

  rule {
    id     = "bronze-tiering"
    status = "Enabled"
    filter { prefix = "bronze/" }
    transition {
      days          = 30
      storage_class = "STANDARD_IA"
    }
    transition {
      days          = 90
      storage_class = "GLACIER"
    }
  }

  rule {
    id     = "silver-tiering"
    status = "Enabled"
    filter { prefix = "silver/" }
    transition {
      days          = 60
      storage_class = "STANDARD_IA"
    }
  }

  rule {
    id     = "expira-resultados-athena"
    status = "Enabled"
    filter { prefix = "athena-results/" }
    expiration { days = 7 }
  }
}
