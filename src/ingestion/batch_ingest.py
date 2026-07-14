"""Ingestão BATCH -> camada Bronze.

Fluxo em nuvem (AWS):
    EventBridge (agendamento) -> Lambda/Glue Job -> S3 s3://<bucket>/bronze/

Fluxo local (este módulo):
    fonte (Base dos Dados / INEP / seed) -> data/bronze/

Princípios da Bronze:
- dado bruto, sem transformação significativa;
- histórico preservado (particionamento por data de ingestão);
- metadados técnicos adicionados (_ingested_at, _source, _ingestion_id).
"""
from __future__ import annotations

import argparse
import io
import uuid
from datetime import datetime, timezone

import pandas as pd

from src import config
from src.ingestion import seed_data
from src.monitoring.metrics import PipelineMetrics
from src.utils.logging_utils import get_logger

logger = get_logger("ingestao.batch")


def _extrair_basedosdados(tabela: str) -> pd.DataFrame:
    """Extrai uma tabela via download direto da Base dos Dados (CSV gzip)."""
    import requests  # importado aqui para o modo seed funcionar offline

    url = config.BASEDOSDADOS_ONE_CLICK.format(tabela=tabela)
    logger.info("Baixando %s", url)
    resp = requests.get(url, timeout=120)
    resp.raise_for_status()
    return pd.read_csv(io.BytesIO(resp.content), compression="gzip")


def extrair(tabela: str, source: str) -> pd.DataFrame:
    """Extrai uma entidade da fonte configurada ('basedosdados' ou 'seed')."""
    if source == "basedosdados":
        return _extrair_basedosdados(tabela)
    if source == "seed":
        return seed_data.gerar_todas()[tabela]
    raise ValueError(f"Fonte desconhecida: {source}")


def gravar_bronze(df: pd.DataFrame, tabela: str, source: str) -> str:
    """Grava o dado bruto em Parquet, particionado pela data de ingestão."""
    agora = datetime.now(timezone.utc)
    df = df.copy()
    df["_ingested_at"] = agora.isoformat()
    df["_source"] = source
    df["_ingestion_id"] = str(uuid.uuid4())

    particao = config.BRONZE_DIR / tabela / f"ingestion_date={agora:%Y-%m-%d}"
    particao.mkdir(parents=True, exist_ok=True)
    destino = particao / f"{tabela}_{agora:%H%M%S}.parquet"
    df.to_parquet(destino, index=False)
    logger.info("Bronze <- %s (%d linhas) em %s", tabela, len(df), destino)
    return str(destino)


def run(source: str = "seed") -> dict:
    """Executa a ingestão batch de todas as entidades."""
    config.ensure_dirs()
    metrics = PipelineMetrics(etapa="ingestao_batch")
    dados = seed_data.gerar_todas() if source == "seed" else None

    for tabela in config.TABELAS_BATCH:
        try:
            df = dados[tabela] if dados is not None else extrair(tabela, source)
            gravar_bronze(df, tabela, source)
            metrics.registrar(tabela, linhas=len(df), status="ok")
        except Exception as exc:  # noqa: BLE001
            logger.error("Falha na ingestão de %s: %s", tabela, exc)
            metrics.registrar(tabela, linhas=0, status="erro", erro=str(exc))
    return metrics.finalizar()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Ingestão batch -> Bronze")
    parser.add_argument(
        "--source",
        choices=["seed", "basedosdados"],
        default="seed",
        help="Fonte dos dados (seed = amostra offline reprodutível)",
    )
    run(parser.parse_args().source)
