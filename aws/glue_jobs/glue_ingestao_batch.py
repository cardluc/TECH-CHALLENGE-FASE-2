"""Glue Job: ingestão batch -> Bronze (versão cloud de batch_ingest.py).

Baixa as tabelas do dataset br_inep_avaliacao_alfabetizacao
(Base dos Dados, download direto) e grava em Parquet na Bronze,
particionado por data de ingestão.
"""
import sys
from datetime import datetime, timezone

from awsglue.utils import getResolvedOptions
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ["BUCKET"])
BUCKET = args["BUCKET"]

# nome interno -> nome oficial na Base dos Dados
TABELAS = {
    "uf": "uf",
    "municipio": "municipio",
    "meta_brasil": "meta_alfabetizacao_brasil",
    "meta_uf": "meta_alfabetizacao_uf",
    "meta_municipio": "meta_alfabetizacao_municipio",
    "alunos": "alunos",
}
URL = (
    "https://storage.googleapis.com/basedosdados-public/"
    "one-click-download/br_inep_avaliacao_alfabetizacao/{t}/{t}.csv.gz"
)

spark = SparkSession.builder.appName("ingestao-batch").getOrCreate()
hoje = datetime.now(timezone.utc).strftime("%Y-%m-%d")

import pandas as pd  # noqa: E402  (leitura HTTP simples; volumes pequenos)

for tabela, nome_oficial in TABELAS.items():
    pdf = pd.read_csv(URL.format(t=nome_oficial), compression="gzip")
    df = spark.createDataFrame(pdf)
    df = df.withColumn("_ingested_at", F.current_timestamp()) \
           .withColumn("_source", F.lit("basedosdados"))
    (
        df.write.mode("append")
        .parquet(f"s3://{BUCKET}/bronze/{tabela}/ingestion_date={hoje}/")
    )
    print(f"Bronze <- {tabela}: {df.count()} linhas")
