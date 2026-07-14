# ---------------------------------------------------------------------------
# Glue: catálogo + jobs batch (bronze->silver->gold) + agendamento
# ---------------------------------------------------------------------------
resource "aws_glue_catalog_database" "lake" {
  name = replace("${var.project}_lake", "-", "_")
}

resource "aws_iam_role" "glue" {
  name = "${var.project}-glue"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action    = "sts:AssumeRole"
      Effect    = "Allow"
      Principal = { Service = "glue.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

resource "aws_iam_role_policy" "glue_s3" {
  name = "acesso-datalake"
  role = aws_iam_role.glue.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["s3:GetObject", "s3:PutObject", "s3:ListBucket"]
      Resource = [aws_s3_bucket.datalake.arn, "${aws_s3_bucket.datalake.arn}/*"]
    }]
  })
}

locals {
  glue_jobs = {
    ingestao_batch   = "glue_ingestao_batch.py"
    bronze_to_silver = "glue_bronze_to_silver.py"
    silver_to_gold   = "glue_silver_to_gold.py"
  }
}

resource "aws_s3_object" "glue_scripts" {
  for_each = local.glue_jobs
  bucket   = aws_s3_bucket.datalake.bucket
  key      = "scripts/${each.value}"
  source   = "${path.module}/../../aws/glue_jobs/${each.value}"
  etag     = filemd5("${path.module}/../../aws/glue_jobs/${each.value}")
}

resource "aws_glue_job" "jobs" {
  for_each     = local.glue_jobs
  name         = "${var.project}-${replace(each.key, "_", "-")}"
  role_arn     = aws_iam_role.glue.arn
  glue_version = "4.0"

  # FinOps: 2 workers G.1X bastam para o volume atual; escalar só se preciso
  number_of_workers = 2
  worker_type       = "G.1X"
  timeout           = 30    # minutos - evita jobs zumbis cobrando DPU-hora

  command {
    script_location = "s3://${aws_s3_bucket.datalake.bucket}/scripts/${each.value}"
    python_version  = "3"
  }

  default_arguments = {
    "--BUCKET"                = aws_s3_bucket.datalake.bucket
    "--DATABASE"              = aws_glue_catalog_database.lake.name
    "--job-bookmark-option"   = "job-bookmark-enable"  # processa só dados novos
    "--enable-metrics"        = "true"
    "--enable-job-insights"   = "true"
  }
}

# Orquestração batch: workflow diário (equivale ao run_pipeline.py local)
resource "aws_glue_trigger" "diario" {
  name     = "${var.project}-batch-diario"
  type     = "SCHEDULED"
  schedule = "cron(0 6 * * ? *)"   # 06:00 UTC, diário

  actions { job_name = aws_glue_job.jobs["ingestao_batch"].name }
}

resource "aws_glue_trigger" "apos_ingestao" {
  name = "${var.project}-apos-ingestao"
  type = "CONDITIONAL"
  predicate {
    conditions {
      job_name = aws_glue_job.jobs["ingestao_batch"].name
      state    = "SUCCEEDED"
    }
  }
  actions { job_name = aws_glue_job.jobs["bronze_to_silver"].name }
}

resource "aws_glue_trigger" "apos_silver" {
  name = "${var.project}-apos-silver"
  type = "CONDITIONAL"
  predicate {
    conditions {
      job_name = aws_glue_job.jobs["bronze_to_silver"].name
      state    = "SUCCEEDED"
    }
  }
  actions { job_name = aws_glue_job.jobs["silver_to_gold"].name }
}

# Crawler cataloga a Gold para consulta imediata no Athena
resource "aws_glue_crawler" "gold" {
  name          = "${var.project}-gold"
  role          = aws_iam_role.glue.arn
  database_name = aws_glue_catalog_database.lake.name

  s3_target { path = "s3://${aws_s3_bucket.datalake.bucket}/gold/" }

  schema_change_policy {
    update_behavior = "UPDATE_IN_DATABASE"
    delete_behavior = "LOG"
  }
}

# Encadeia o crawler ao fim do pipeline: Gold catalogada automaticamente
# após o sucesso do job silver_to_gold (sem passo manual).
resource "aws_glue_trigger" "apos_gold_crawler" {
  name = "${var.project}-apos-gold-crawler"
  type = "CONDITIONAL"
  predicate {
    conditions {
      job_name = aws_glue_job.jobs["silver_to_gold"].name
      state    = "SUCCEEDED"
    }
  }
  actions {
    crawler_name = aws_glue_crawler.gold.name
  }
}
