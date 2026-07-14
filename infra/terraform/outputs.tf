output "bucket_datalake" {
  value = aws_s3_bucket.datalake.bucket
}

output "kinesis_stream" {
  value = aws_kinesis_stream.eventos.name
}

output "athena_workgroup" {
  value = aws_athena_workgroup.analitico.name
}

output "glue_database" {
  value = aws_glue_catalog_database.lake.name
}
