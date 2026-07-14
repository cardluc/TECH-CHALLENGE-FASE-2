"""Orquestrador local do pipeline híbrido (end-to-end).

Sequência (localmente emula o que EventBridge + Step Functions/Glue
Workflows fazem na AWS):

    1. Ingestão BATCH        -> Bronze
    2. Produtor de STREAMING -> fila (Kinesis simulado)
    3. Consumidor STREAMING  -> Bronze (micro-batch)
    4. Bronze -> Silver      (limpeza + integração + qualidade)
    5. Silver -> Gold        (datasets analíticos)

Uso:
    python -m pipelines.run_pipeline [--source seed|basedosdados] [--eventos N]
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.ingestion import batch_ingest, streaming_consumer, streaming_producer
from src.transform import bronze_to_silver, silver_to_gold
from src.utils.logging_utils import get_logger

logger = get_logger("orquestrador")


def _checar(resumo: dict, etapa: str) -> None:
    """Fail-fast do orquestrador: aborta se a etapa registrou falhas."""
    if resumo.get("falhas", 0):
        raise SystemExit(f"Etapa '{etapa}' registrou falhas - pipeline interrompido.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Pipeline híbrido - Alfabetização")
    parser.add_argument("--source", choices=["seed", "basedosdados"], default="seed")
    parser.add_argument("--eventos", type=int, default=100)
    args = parser.parse_args()

    logger.info("==== 1/5 Ingestão batch (%s) ====", args.source)
    _checar(batch_ingest.run(source=args.source), "ingestao_batch")

    logger.info("==== 2/5 Streaming: produzindo %d eventos ====", args.eventos)
    streaming_producer.run(n_eventos=args.eventos)

    logger.info("==== 3/5 Streaming: consumindo micro-batch ====")
    _checar(streaming_consumer.run(), "ingestao_streaming")

    logger.info("==== 4/5 Bronze -> Silver ====")
    bronze_to_silver.run()  # levanta exceção se a qualidade reprovar

    logger.info("==== 5/5 Silver -> Gold ====")
    silver_to_gold.run()

    logger.info("Pipeline concluído com sucesso.")


if __name__ == "__main__":
    main()
