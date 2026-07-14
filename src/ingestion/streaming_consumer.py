"""Ingestão STREAMING - consumidor (micro-batch) -> Bronze.

Consome os eventos da fila (Kinesis, em nuvem; fila em disco, local),
agrupa em micro-batches e persiste em Parquet na camada Bronze,
particionado por tipo de evento e data.

Em nuvem, este código corresponde à Lambda `stream_processor`
(ver aws/lambda_stream_processor.py) disparada pelo Kinesis.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone

import pandas as pd

from src import config
from src.monitoring.metrics import PipelineMetrics
from src.utils.logging_utils import get_logger

logger = get_logger("ingestao.streaming.consumer")


def _checkpoint_path():
    return config.STREAM_QUEUE_DIR / "_checkpoint.txt"


def ler_fila() -> tuple[list[dict], list[str]]:
    """Lê os eventos ainda não processados da fila local.

    Retorna (eventos, ids). O checkpoint NÃO é avançado aqui:
    isso só acontece depois da persistência bem-sucedida na Bronze
    (semântica at-least-once - nenhum evento é marcado como
    processado antes de estar gravado em disco).
    """
    checkpoint = _checkpoint_path()
    processados = set(checkpoint.read_text().split()) if checkpoint.exists() else set()

    eventos, novos_ids = [], []
    for arq in sorted(config.STREAM_QUEUE_DIR.glob("*.json")):
        if arq.stem in processados:
            continue
        registro = json.loads(arq.read_text())
        eventos.append(registro["data"])
        novos_ids.append(arq.stem)
    return eventos, novos_ids


def avancar_checkpoint(ids: list[str]) -> None:
    """Marca eventos como processados - chamado APÓS a persistência.

    Premissa: um único consumidor por fila (mesmo modelo do Kinesis,
    onde cada shard tem um consumidor por grupo).
    """
    if ids:
        with _checkpoint_path().open("a") as f:
            f.write("\n".join(ids) + "\n")


def gravar_bronze_streaming(eventos: list[dict]) -> dict[str, int]:
    """Persiste eventos em bronze/eventos/<tipo>/event_date=YYYY-MM-DD/."""
    if not eventos:
        return {}
    df = pd.DataFrame(eventos)
    df["_ingested_at"] = datetime.now(timezone.utc).isoformat()
    df["_source"] = "streaming"

    contagens: dict[str, int] = {}
    agora = datetime.now(timezone.utc)
    for tipo, grupo in df.groupby("event_type"):
        particao = (
            config.BRONZE_DIR / "eventos" / str(tipo) / f"event_date={agora:%Y-%m-%d}"
        )
        particao.mkdir(parents=True, exist_ok=True)
        destino = particao / f"batch_{agora:%H%M%S%f}.parquet"
        grupo.to_parquet(destino, index=False)
        contagens[str(tipo)] = len(grupo)
        logger.info("Bronze/streaming <- %s (%d eventos)", tipo, len(grupo))
    return contagens


def run() -> dict:
    """Consome a fila e grava o micro-batch na Bronze."""
    config.ensure_dirs()
    metrics = PipelineMetrics(etapa="ingestao_streaming")
    try:
        eventos, ids = ler_fila()
        contagens = gravar_bronze_streaming(eventos)
        avancar_checkpoint(ids)  # só depois da escrita concluída
        for tipo, n in contagens.items():
            metrics.registrar(f"eventos_{tipo}", linhas=n, status="ok")
        if not eventos:
            logger.info("Fila vazia - nada a consumir")
    except Exception as exc:  # noqa: BLE001
        logger.error("Falha no consumo de streaming: %s", exc)
        metrics.registrar("eventos", linhas=0, status="erro", erro=str(exc))
    return metrics.finalizar()


if __name__ == "__main__":
    run()
