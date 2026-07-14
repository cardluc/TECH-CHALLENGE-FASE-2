"""Transformação Silver -> Gold (camada analítica).

Datasets prontos para consumo por dashboards, análises estatísticas
e treinamento de modelos de ML:

1. gold_indicador_municipio  - ICA por município/ano vs. meta (gap, atingimento);
2. gold_indicador_uf         - ICA por UF/ano vs. meta;
3. gold_evolucao_brasil      - evolução temporal do indicador nacional;
4. gold_ml_features          - features por município para modelos preditivos.

Em nuvem, corresponde ao Glue Job `silver_to_gold`; as tabelas são
catalogadas no Glue Data Catalog e consultáveis via Athena.
"""
from __future__ import annotations

import pandas as pd

from src import config
from src.monitoring.metrics import PipelineMetrics
from src.utils.logging_utils import get_logger

logger = get_logger("transform.gold")


def ler_silver(nome: str) -> pd.DataFrame:
    base = config.SILVER_DIR / nome
    if not base.exists():
        raise FileNotFoundError(f"Sem dados na Silver para '{nome}'")
    df = pd.read_parquet(base)  # reconstrói partições hive automaticamente
    if "ano" in df.columns:
        df["ano"] = df["ano"].astype("int64")
    return df


def _ica(grupo: pd.DataFrame) -> float:
    """Indicador Criança Alfabetizada = % de alunos com proficiência >= corte."""
    return round(100.0 * grupo["alfabetizado"].mean(), 1)


def construir_indicador_municipio(alunos, municipio, meta_municipio) -> pd.DataFrame:
    ind = (
        alunos.groupby(["ano", "id_municipio"])
        .agg(
            indicador_alfabetizacao=("alfabetizado", lambda s: round(100 * s.mean(), 1)),
            alunos_avaliados=("id_aluno", "count"),
            proficiencia_media=("proficiencia_lp", lambda s: round(s.mean(), 1)),
        )
        .reset_index()
    )
    ind = ind.merge(
        municipio[["id_municipio", "nome_municipio", "sigla_uf", "nome_uf"]],
        on="id_municipio", how="left",
    )
    ind = ind.merge(meta_municipio, on=["ano", "id_municipio"], how="left")
    ind["gap_meta"] = (ind["indicador_alfabetizacao"] - ind["meta"]).round(1)
    ind["atingiu_meta"] = ind["gap_meta"] >= 0
    return ind


def construir_indicador_uf(ind_mun: pd.DataFrame, meta_uf: pd.DataFrame) -> pd.DataFrame:
    uf = (
        ind_mun.groupby(["ano", "sigla_uf", "nome_uf"])
        .apply(
            lambda g: pd.Series(
                {
                    "indicador_alfabetizacao": round(
                        (g["indicador_alfabetizacao"] * g["alunos_avaliados"]).sum()
                        / g["alunos_avaliados"].sum(), 1,
                    ),
                    "alunos_avaliados": g["alunos_avaliados"].sum(),
                    "municipios": g["id_municipio"].nunique(),
                }
            ),
            include_groups=False,
        )
        .reset_index()
    )
    uf = uf.merge(meta_uf, on=["ano", "sigla_uf"], how="left")
    uf["gap_meta"] = (uf["indicador_alfabetizacao"] - uf["meta"]).round(1)
    uf["atingiu_meta"] = uf["gap_meta"] >= 0
    return uf


def construir_evolucao_brasil(ind_uf: pd.DataFrame, meta_brasil: pd.DataFrame) -> pd.DataFrame:
    br = (
        ind_uf.groupby("ano")
        .apply(
            lambda g: pd.Series(
                {
                    "indicador_alfabetizacao": round(
                        (g["indicador_alfabetizacao"] * g["alunos_avaliados"]).sum()
                        / g["alunos_avaliados"].sum(), 1,
                    ),
                    "alunos_avaliados": g["alunos_avaliados"].sum(),
                }
            ),
            include_groups=False,
        )
        .reset_index()
    )
    br = br.merge(meta_brasil, on="ano", how="left")
    br["gap_meta"] = (br["indicador_alfabetizacao"] - br["meta"]).round(1)
    br["variacao_anual_pp"] = br["indicador_alfabetizacao"].diff().round(1)
    return br


def construir_ml_features(ind_mun: pd.DataFrame, alunos: pd.DataFrame) -> pd.DataFrame:
    """Features por município/ano para prever o atingimento da meta do ano.

    Desenho SEM vazamento de dados (data leakage):
    - o alvo (`target_atingiu_meta`) refere-se ao ano da linha;
    - TODAS as features usam apenas informação disponível ANTES
      desse ano (valores defasados) ou conhecida com antecedência
      (a meta pactuada do ano);
    - o ICA, o gap e o atingimento do próprio ano NÃO entram como
      features - deriva-se o alvo deles, portanto seriam vazamento.

    Cenário de uso: no início do ano letivo t, prever se o município
    atingirá a meta de t usando o histórico até t-1.
    """
    rede = (
        alunos.assign(municipal=alunos["rede"].eq("municipal"))
        .groupby(["ano", "id_municipio"])["municipal"].mean()
        .rename("pct_rede_municipal").round(3).reset_index()
    )
    base = ind_mun.merge(rede, on=["ano", "id_municipio"], how="left")
    base = base.sort_values(["id_municipio", "ano"])
    grp = base.groupby("id_municipio")

    feats = base[["ano", "id_municipio", "nome_municipio", "sigla_uf"]].copy()
    # --- features (somente informação passada ou pactuada) ---
    feats["ica_ano_anterior"] = grp["indicador_alfabetizacao"].shift(1)
    feats["ica_dois_anos_atras"] = grp["indicador_alfabetizacao"].shift(2)
    feats["delta_ica_anterior"] = (
        feats["ica_ano_anterior"] - feats["ica_dois_anos_atras"]
    ).round(1)
    feats["pct_rede_municipal_anterior"] = grp["pct_rede_municipal"].shift(1)
    feats["meta_do_ano"] = base["meta"]  # pactuada com antecedência
    feats["distancia_meta_partida"] = (
        feats["meta_do_ano"] - feats["ica_ano_anterior"]
    ).round(1)
    # --- alvo ---
    feats["target_atingiu_meta"] = base["atingiu_meta"].astype("boolean")

    # sem histórico anterior não há como prever -> fora do dataset de treino
    feats = feats.dropna(subset=["ica_ano_anterior", "meta_do_ano"])
    return feats.reset_index(drop=True)


def gravar_gold(df, nome):
    destino = config.GOLD_DIR / nome
    destino.mkdir(parents=True, exist_ok=True)
    # particionamento por ano: reduz varredura de dados no Athena (FinOps)
    if "ano" in df.columns and df["ano"].nunique() > 1:
        for ano, grupo in df.groupby("ano"):
            pasta = destino / f"ano={ano}"
            pasta.mkdir(parents=True, exist_ok=True)
            # padrão hive: coluna de partição fica no caminho, não no arquivo
            grupo.drop(columns=["ano"]).to_parquet(pasta / "part-000.parquet", index=False)
    else:
        df.to_parquet(destino / "part-000.parquet", index=False)
    logger.info("Gold <- %s (%d linhas)", nome, len(df))


def run() -> dict:
    config.ensure_dirs()
    metrics = PipelineMetrics(etapa="silver_to_gold")

    alunos = ler_silver("alunos")
    municipio = ler_silver("municipio")
    meta_municipio = ler_silver("meta_municipio")
    meta_uf = ler_silver("meta_uf")
    meta_brasil = ler_silver("meta_brasil")

    ind_mun = construir_indicador_municipio(alunos, municipio, meta_municipio)
    ind_uf = construir_indicador_uf(ind_mun, meta_uf)
    evolucao = construir_evolucao_brasil(ind_uf, meta_brasil)
    ml = construir_ml_features(ind_mun, alunos)

    for nome, df in {
        "gold_indicador_municipio": ind_mun,
        "gold_indicador_uf": ind_uf,
        "gold_evolucao_brasil": evolucao,
        "gold_ml_features": ml,
    }.items():
        gravar_gold(df, nome)
        metrics.registrar(nome, linhas=len(df), status="ok")
    return metrics.finalizar()


if __name__ == "__main__":
    run()
