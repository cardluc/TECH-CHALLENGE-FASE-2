"""Glue Job: Silver -> Gold em PySpark (versão cloud de silver_to_gold.py)."""
import sys

from awsglue.utils import getResolvedOptions
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ["BUCKET"])
BUCKET = args["BUCKET"]

spark = SparkSession.builder.appName("silver-to-gold").getOrCreate()
ler = lambda t: spark.read.parquet(f"s3://{BUCKET}/silver/{t}/")  # noqa: E731

alunos = ler("alunos")
municipio = ler("municipio")
meta_municipio = ler("meta_municipio")
meta_uf = ler("meta_uf")
meta_brasil = ler("meta_brasil")

# 1. indicador por município ---------------------------------------------------
ind_mun = (
    alunos.groupBy("ano", "id_municipio")
    .agg(
        F.round(100 * F.avg(F.col("alfabetizado").cast("double")), 1).alias("indicador_alfabetizacao"),
        F.count("id_aluno").alias("alunos_avaliados"),
        F.round(F.avg("proficiencia_lp"), 1).alias("proficiencia_media"),
    )
    .join(municipio.select("id_municipio", "nome_municipio", "sigla_uf", "nome_uf"), "id_municipio", "left")
    .join(meta_municipio, ["ano", "id_municipio"], "left")
    .withColumn("gap_meta", F.round(F.col("indicador_alfabetizacao") - F.col("meta"), 1))
    .withColumn("atingiu_meta", F.col("gap_meta") >= 0)
)

# 2. indicador por UF -----------------------------------------------------------
ind_uf = (
    ind_mun.groupBy("ano", "sigla_uf", "nome_uf")
    .agg(
        F.round(
            F.sum(F.col("indicador_alfabetizacao") * F.col("alunos_avaliados"))
            / F.sum("alunos_avaliados"), 1,
        ).alias("indicador_alfabetizacao"),
        F.sum("alunos_avaliados").alias("alunos_avaliados"),
        F.countDistinct("id_municipio").alias("municipios"),
    )
    .join(meta_uf, ["ano", "sigla_uf"], "left")
    .withColumn("gap_meta", F.round(F.col("indicador_alfabetizacao") - F.col("meta"), 1))
    .withColumn("atingiu_meta", F.col("gap_meta") >= 0)
)

# 3. evolução Brasil -------------------------------------------------------------
evolucao = (
    ind_uf.groupBy("ano")
    .agg(
        F.round(
            F.sum(F.col("indicador_alfabetizacao") * F.col("alunos_avaliados"))
            / F.sum("alunos_avaliados"), 1,
        ).alias("indicador_alfabetizacao"),
        F.sum("alunos_avaliados").alias("alunos_avaliados"),
    )
    .join(meta_brasil, "ano", "left")
    .withColumn("gap_meta", F.round(F.col("indicador_alfabetizacao") - F.col("meta"), 1))
)

# 4. features para ML -------------------------------------------------------------
from pyspark.sql.window import Window  # noqa: E402

w = Window.partitionBy("id_municipio").orderBy("ano")
ml = (
    ind_mun
    .withColumn("ica_ano_anterior", F.lag("indicador_alfabetizacao").over(w))
    .withColumn("delta_ica", F.round(F.col("indicador_alfabetizacao") - F.col("ica_ano_anterior"), 1))
)

for nome, df in {
    "gold_indicador_municipio": ind_mun,
    "gold_indicador_uf": ind_uf,
    "gold_evolucao_brasil": evolucao,
    "gold_ml_features": ml,
}.items():
    df.write.mode("overwrite").partitionBy("ano").parquet(f"s3://{BUCKET}/gold/{nome}/")
