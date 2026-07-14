"""Glue Job: Bronze -> Silver em PySpark (versão cloud de bronze_to_silver.py).

Aplica as mesmas regras da versão local: deduplicação, tratamento de
nulos, padronização de tipos, faixas válidas, normalização de chaves
e integração das bases (dimensões + fatos + eventos de streaming).
"""
import sys

from awsglue.utils import getResolvedOptions
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ["BUCKET"])
BUCKET = args["BUCKET"]
CORTE_ALFABETIZACAO = 743.0

spark = SparkSession.builder.appName("bronze-to-silver").getOrCreate()
ler = lambda t: spark.read.parquet(f"s3://{BUCKET}/bronze/{t}/")  # noqa: E731

# --- dimensões -------------------------------------------------------------
uf = ler("uf").dropDuplicates(["sigla_uf"])
municipio = (
    ler("municipio")
    .dropDuplicates(["id_municipio"])
    .withColumn("sigla_uf", F.upper(F.trim("sigla_uf")))
    .join(uf.select("sigla_uf"), "sigla_uf", "left_semi")   # UFs válidas
    .fillna({"nome_municipio": "NAO_INFORMADO"})
    .join(uf.select("sigla_uf", "id_uf", "nome_uf"), "sigla_uf", "left")
)

# --- metas ------------------------------------------------------------------
def tratar_metas(df, chave):
    return (
        df.dropDuplicates(chave)
        .withColumn("meta", F.col("meta").cast("double"))
        .filter((F.col("meta") > 0) & (F.col("meta") <= 100))
    )

meta_brasil = tratar_metas(ler("meta_brasil"), ["ano"])
meta_uf = tratar_metas(ler("meta_uf"), ["ano", "sigla_uf"])
meta_municipio = tratar_metas(ler("meta_municipio"), ["ano", "id_municipio"]) \
    .join(municipio.select("id_municipio"), "id_municipio", "left_semi")

# --- fato alunos + integração streaming -------------------------------------
alunos = (
    ler("alunos")
    .dropDuplicates(["ano", "id_aluno"])
    .withColumn("proficiencia_lp", F.col("proficiencia_lp").cast("double"))
    .filter(F.col("proficiencia_lp").between(250, 1250))
    .join(municipio.select("id_municipio"), "id_municipio", "left_semi")
)

try:  # eventos de streaming (novas medições) integrados ao fato
    medicoes = (
        spark.read.json(f"s3://{BUCKET}/bronze/eventos/nova_medicao/")
        .select("ano", "id_aluno", "id_municipio", "sigla_uf", "rede", "proficiencia_lp")
        .join(municipio.select("id_municipio"), "id_municipio", "left_semi")
    )
    alunos = alunos.unionByName(medicoes, allowMissingColumns=True) \
                   .dropDuplicates(["ano", "id_aluno"])
except Exception:
    pass  # sem eventos ainda

alunos = alunos.withColumn(
    "alfabetizado", F.col("proficiencia_lp") >= F.lit(CORTE_ALFABETIZACAO)
)

# --- qualidade (fail-fast) ---------------------------------------------------
assert alunos.groupBy("ano", "id_aluno").count().filter("count > 1").count() == 0
assert municipio.filter(F.col("id_municipio").isNull()).count() == 0

# --- gravação ----------------------------------------------------------------
gravar = lambda df, nome, part=None: (  # noqa: E731
    df.write.mode("overwrite").partitionBy(part).parquet(f"s3://{BUCKET}/silver/{nome}/")
    if part else
    df.write.mode("overwrite").parquet(f"s3://{BUCKET}/silver/{nome}/")
)
gravar(uf, "uf")
gravar(municipio, "municipio")
gravar(meta_brasil, "meta_brasil")
gravar(meta_uf, "meta_uf")
gravar(meta_municipio, "meta_municipio")
gravar(alunos, "alunos", "ano")
