"""Transformação Bronze -> Silver.

Responsabilidades desta camada:
- limpeza de dados (duplicidades, valores fora de faixa);
- tratamento de valores ausentes;
- padronização de nomes e tipos;
- validação de consistência e normalização de chaves;
- INTEGRAÇÃO das bases (dimensões + fatos + eventos de streaming).

Em nuvem, corresponde ao Glue Job `bronze_to_silver`
(ver aws/glue_jobs/glue_bronze_to_silver.py), em PySpark.
"""
from __future__ import annotations

import pandas as pd

from src import config
from src.monitoring.metrics import PipelineMetrics
from src.quality.checks import validar_silver
from src.utils.logging_utils import get_logger

logger = get_logger("transform.silver")

SIGLAS_VALIDAS = {
    "AC", "AL", "AP", "AM", "BA", "CE", "DF", "ES", "GO", "MA", "MT", "MS",
    "MG", "PA", "PB", "PR", "PE", "PI", "RJ", "RN", "RS", "RO", "RR", "SC",
    "SP", "SE", "TO",
}
COLS_TECNICAS = ["_ingested_at", "_source", "_ingestion_id"]


def ler_bronze(tabela: str) -> pd.DataFrame:
    """Lê o SNAPSHOT mais recente de uma entidade na Bronze.

    Modelo adotado: SNAPSHOT — cada ingestão batch grava a tabela
    completa; o processamento usa a versão mais recente, resolvida
    pela coluna técnica `_ingested_at` (não pelo nome do arquivo).
    Os snapshots anteriores permanecem armazenados para auditoria
    e reprocessamento (histórico preservado no armazenamento).
    """
    arquivos = sorted((config.BRONZE_DIR / tabela).rglob("*.parquet"))
    if not arquivos:
        raise FileNotFoundError(f"Sem dados na Bronze para '{tabela}'")
    todos = pd.concat([pd.read_parquet(a) for a in arquivos], ignore_index=True)
    # snapshot vigente = ingestão com o _ingested_at mais recente
    df = todos[todos["_ingested_at"] == todos["_ingested_at"].max()]
    return df.drop(columns=[c for c in COLS_TECNICAS if c in df.columns]).reset_index(drop=True)


def ler_bronze_eventos(tipo: str) -> pd.DataFrame:
    """Lê todos os eventos de streaming de um tipo (histórico completo)."""
    base = config.BRONZE_DIR / "eventos" / tipo
    arquivos = sorted(base.rglob("*.parquet")) if base.exists() else []
    if not arquivos:
        return pd.DataFrame()
    return pd.concat([pd.read_parquet(a) for a in arquivos], ignore_index=True)


# ---------------------------------------------------------------------------
# Limpeza por entidade
# ---------------------------------------------------------------------------
def tratar_uf(df: pd.DataFrame) -> pd.DataFrame:
    df = df.drop_duplicates(subset=["sigla_uf"]).copy()
    df["id_uf"] = df["id_uf"].astype("int64")
    df["sigla_uf"] = df["sigla_uf"].str.upper().str.strip()
    return df.sort_values("sigla_uf").reset_index(drop=True)


def tratar_municipio(df: pd.DataFrame) -> pd.DataFrame:
    df = df.drop_duplicates(subset=["id_municipio"]).copy()
    df["id_municipio"] = df["id_municipio"].astype("int64")
    df["sigla_uf"] = df["sigla_uf"].str.upper().str.strip()
    # remove chaves territoriais inválidas (sigla fora do padrão IBGE)
    invalidas = ~df["sigla_uf"].isin(SIGLAS_VALIDAS)
    if invalidas.any():
        logger.warning("Removendo %d município(s) com UF inválida", invalidas.sum())
        df = df[~invalidas]
    # valores ausentes: nome recuperável pelo código IBGE -> placeholder auditável
    df["nome_municipio"] = df["nome_municipio"].fillna("NAO_INFORMADO")
    return df.reset_index(drop=True)


def tratar_metas(df: pd.DataFrame, chave: list[str]) -> pd.DataFrame:
    df = df.drop_duplicates(subset=chave, keep="last").copy()
    df["ano"] = df["ano"].astype("int64")
    df["meta"] = pd.to_numeric(df["meta"], errors="coerce")
    # percentuais válidos: (0, 100]
    fora = (df["meta"] <= 0) | (df["meta"] > 100)
    if fora.any():
        logger.warning("Removendo %d meta(s) fora de faixa", fora.sum())
        df = df[~fora]
    return df.dropna(subset=["meta"]).reset_index(drop=True)


def tratar_alunos(df: pd.DataFrame, municipios: pd.DataFrame) -> pd.DataFrame:
    antes = len(df)
    df = df.drop_duplicates(subset=["ano", "id_aluno"]).copy()
    logger.info("Alunos: %d duplicidades removidas", antes - len(df))

    df["proficiencia_lp"] = pd.to_numeric(df["proficiencia_lp"], errors="coerce")
    # escala Saeb plausível para alfabetização: [250, 1250]
    fora = (df["proficiencia_lp"] < 250) | (df["proficiencia_lp"] > 1250)
    df.loc[fora, "proficiencia_lp"] = pd.NA
    logger.info("Alunos: %d proficiências fora de faixa anuladas", int(fora.sum()))

    # valores ausentes de proficiência: aluno não avaliado -> excluído do cálculo
    df = df.dropna(subset=["proficiencia_lp"])

    # normalização de chaves: só municípios existentes na dimensão
    validos = set(municipios["id_municipio"])
    orfaos = ~df["id_municipio"].isin(validos)
    if orfaos.any():
        logger.warning("Alunos: %d registros com chave de município órfã removidos", orfaos.sum())
        df = df[~orfaos]

    df["alfabetizado"] = df["proficiencia_lp"] >= config.PONTO_CORTE_ALFABETIZACAO
    return df.reset_index(drop=True)


def integrar_streaming_alunos(alunos: pd.DataFrame, municipios: pd.DataFrame) -> pd.DataFrame:
    """Integra eventos 'nova_medicao' (streaming) ao fato de alunos."""
    eventos = ler_bronze_eventos("nova_medicao")
    if eventos.empty:
        return alunos
    novos = eventos.rename(columns={})[
        ["ano", "id_aluno", "id_municipio", "sigla_uf", "rede", "proficiencia_lp"]
    ].copy()
    novos = novos[novos["id_municipio"].isin(set(municipios["id_municipio"]))]
    novos["alfabetizado"] = novos["proficiencia_lp"] >= config.PONTO_CORTE_ALFABETIZACAO
    combinado = pd.concat([alunos, novos], ignore_index=True)
    combinado = combinado.drop_duplicates(subset=["ano", "id_aluno"], keep="last")
    logger.info("Streaming: %d novas medições integradas ao fato de alunos", len(novos))
    return combinado


def integrar_streaming_metas(meta_municipio: pd.DataFrame, municipios: pd.DataFrame) -> pd.DataFrame:
    """Integra eventos 'atualizacao_meta' (streaming): upsert por ano+município.

    Em caso de múltiplas atualizações para a mesma chave, vale a de
    event_time mais recente (last-write-wins).

    Política dos demais tipos de evento:
    - 'nova_medicao'          -> integrada ao fato de alunos (função acima);
    - 'atualizacao_indicador' -> NÃO altera a Silver: o indicador é sempre
      recalculado a partir dos microdados de alunos (fonte da verdade).
      Os eventos permanecem na Bronze para auditoria.
    """
    eventos = ler_bronze_eventos("atualizacao_meta")
    if eventos.empty:
        return meta_municipio
    novas = (
        eventos.sort_values("event_time")
        [["ano", "id_municipio", "meta"]]
        .drop_duplicates(subset=["ano", "id_municipio"], keep="last")
    )
    novas = novas[novas["id_municipio"].isin(set(municipios["id_municipio"]))]
    combinado = pd.concat([meta_municipio, novas], ignore_index=True)
    combinado = combinado.drop_duplicates(subset=["ano", "id_municipio"], keep="last")
    logger.info("Streaming: %d atualizações de meta aplicadas (upsert)", len(novas))
    return combinado.reset_index(drop=True)


def gravar_silver(df, nome, particao_por=None):
    destino = config.SILVER_DIR / nome
    destino.mkdir(parents=True, exist_ok=True)
    if particao_por:
        for valor, grupo in df.groupby(particao_por):
            pasta = destino / f"{particao_por}={valor}"
            pasta.mkdir(parents=True, exist_ok=True)
            # padrão hive: coluna de partição fica no caminho, não no arquivo
            grupo.drop(columns=[particao_por]).to_parquet(pasta / "part-000.parquet", index=False)
    else:
        df.to_parquet(destino / "part-000.parquet", index=False)
    logger.info("Silver <- %s (%d linhas)", nome, len(df))


def run() -> dict:
    config.ensure_dirs()
    metrics = PipelineMetrics(etapa="bronze_to_silver")

    uf = tratar_uf(ler_bronze("uf"))
    municipio = tratar_municipio(ler_bronze("municipio"))
    # integração dimensional: município ganha os atributos da UF
    municipio = municipio.merge(uf, on="sigla_uf", how="left", validate="m:1")

    meta_brasil = tratar_metas(ler_bronze("meta_brasil"), chave=["ano"])
    meta_uf = tratar_metas(ler_bronze("meta_uf"), chave=["ano", "sigla_uf"])
    meta_municipio = tratar_metas(ler_bronze("meta_municipio"), chave=["ano", "id_municipio"])
    # normalização de chaves das metas municipais
    meta_municipio = meta_municipio[
        meta_municipio["id_municipio"].isin(set(municipio["id_municipio"]))
    ]
    # integração dos eventos de meta (streaming) - upsert
    meta_municipio = integrar_streaming_metas(meta_municipio, municipio)

    alunos = tratar_alunos(ler_bronze("alunos"), municipio)
    alunos = integrar_streaming_alunos(alunos, municipio)

    tabelas = {
        "uf": uf,
        "municipio": municipio,
        "meta_brasil": meta_brasil,
        "meta_uf": meta_uf,
        "meta_municipio": meta_municipio,
        "alunos": alunos,
    }
    # validação de qualidade pós-tratamento (falha o job se houver erro crítico)
    relatorio = validar_silver(tabelas)
    if relatorio["erros_criticos"]:
        metrics.registrar("qualidade", linhas=0, status="erro", erro=str(relatorio["erros_criticos"]))
        metrics.finalizar()
        raise RuntimeError(f"Qualidade reprovada: {relatorio['erros_criticos']}")

    for nome, df in tabelas.items():
        gravar_silver(df, nome, particao_por="ano" if nome == "alunos" else None)
        metrics.registrar(nome, linhas=len(df), status="ok")
    return metrics.finalizar()


if __name__ == "__main__":
    run()
