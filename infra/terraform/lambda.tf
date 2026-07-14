# ---------------------------------------------------------------------------
# Lambda consumidora do Kinesis -> grava micro-batches na Bronze
# ---------------------------------------------------------------------------
data "archive_file" "stream_processor" {
  type        = "zip"
  source_file = "${path.module}/../../aws/lambda_stream_processor.py"
  output_path = "${path.module}/build/stream_processor.zip"
}

resource "aws_iam_role" "lambda_stream" {
  name = "${var.project}-lambda-stream"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action    = "sts:AssumeRole"
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy" "lambda_stream" {
  name = "acesso-kinesis-s3"
  role = aws_iam_role.lambda_stream.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["kinesis:GetRecords", "kinesis:GetShardIterator", "kinesis:DescribeStream", "kinesis:ListShards"]
        Resource = aws_kinesis_stream.eventos.arn
      },
      {
        Effect   = "Allow"
        Action   = ["s3:PutObject"]
        Resource = "${aws_s3_bucket.datalake.arn}/bronze/*"
      },
      {
        Effect   = "Allow"
        Action   = ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"]
        Resource = "*"
      }
    ]
  })
}

resource "aws_lambda_function" "stream_processor" {
  function_name = "${var.project}-stream-processor"
  role          = aws_iam_role.lambda_stream.arn
  runtime       = "python3.12"
  handler       = "lambda_stream_processor.handler"
  filename      = data.archive_file.stream_processor.output_path
  timeout       = 60
  memory_size   = 256   # FinOps: dimensionado para micro-batches pequenos

  environment {
    variables = { BUCKET = aws_s3_bucket.datalake.bucket }
  }
}

# gatilho: consome o stream em lotes (micro-batching reduz invocações)
resource "aws_lambda_event_source_mapping" "kinesis" {
  event_source_arn                   = aws_kinesis_stream.eventos.arn
  function_name                      = aws_lambda_function.stream_processor.arn
  starting_position                  = "LATEST"
  batch_size                         = 200
  maximum_batching_window_in_seconds = 60
}
