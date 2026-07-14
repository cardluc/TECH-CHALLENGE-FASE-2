"""Observabilidade do pipeline.

Coleta métricas operacionais de cada etapa (volume, duração, falhas)
e persiste em data/monitoring/ como JSON.

Em nuvem, estas métricas viram métricas customizadas no CloudWatch
(namespace `AlfabetizacaoPipeline`), com alarmes -> SNS para:
- falhas de ingestão (status=erro);
- latência acima do limiar;
- volume anômalo (queda brusca de linhas processadas).
"""
from __future__ import annotations

import json
import time
from datetime import datetime, timezone

from src import config
from src.utils.logging_utils import get_logger

logger = get_logger("monitoring")


class PipelineMetrics:
    def __init__(self, etapa: str):
        self.etapa = etapa
        self.inicio = time.perf_counter()
        self.registros: list[dict] = []

    def registrar(self, entidade: str, linhas: int, status: str, erro: str | None = None) -> None:
        self.registros.append(
            {"entidade": entidade, "linhas": linhas, "status": status, "erro": erro}
        )

    def finalizar(self) -> dict:
        duracao = round(time.perf_counter() - self.inicio, 3)
        resumo = {
            "etapa": self.etapa,
            "executado_em": datetime.now(timezone.utc).isoformat(),
            "duracao_segundos": duracao,
            "linhas_processadas": sum(r["linhas"] for r in self.registros),
            "falhas": sum(1 for r in self.registros if r["status"] == "erro"),
            "detalhes": self.registros,
        }
        config.MONITORING_DIR.mkdir(parents=True, exist_ok=True)
        destino = (
            config.MONITORING_DIR
            / f"metrics_{self.etapa}_{datetime.now(timezone.utc):%Y%m%d_%H%M%S}.json"
        )
        destino.write_text(json.dumps(resumo, ensure_ascii=False, indent=2))
        nivel = logger.warning if resumo["falhas"] else logger.info
        nivel(
            "Etapa %s: %d linhas, %d falhas, %.2fs",
            self.etapa, resumo["linhas_processadas"], resumo["falhas"], duracao,
        )
        return resumo
