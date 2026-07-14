"""Ingestão STREAMING - produtor de eventos.

Simula sistemas estaduais/municipais publicando, em tempo quase real,
atualizações do indicador de alfabetização e novas medições de
proficiência.

Fluxo em nuvem (AWS):
    Produtor -> Kinesis Data Stream -> Lambda (consumidor) -> S3 bronze/streaming/

Fluxo local (este módulo):
    Produtor -> data/stream_queue/*.json (fila em disco que emula o stream)

O envelope do evento segue o formato do Kinesis (partition_key + data),
de modo que o mesmo consumidor lógico funcione nos dois ambientes.
"""
from __future__ import annotations

import argparse
import json
import time
import uuid
from datetime import datetime, timezone

import numpy as np

from src import config
from src.ingestion.seed_data import UFS, id_municipio_seed
from src.utils.logging_utils import get_logger

logger = get_logger("ingestao.streaming.producer")

TIPOS_EVENTO = [
    "atualizacao_indicador",   # revisão do ICA de um município
    "nova_medicao",            # nova medição de proficiência de aluno
    "atualizacao_meta",        # revisão de meta pactuada
]


def _gerar_evento(rng: np.random.Generator) -> dict:
    id_uf, sigla, _, base = UFS[rng.integers(0, len(UFS))]
    # id reconstruído pela MESMA regra determinística da dimensão
    # (seed_data.id_municipio_seed) -> todo evento referencia um
    # município que existe, como faria um sistema estadual real
    indice = int(rng.integers(1, config.MUNICIPIOS_POR_UF + 1))
    id_municipio = id_municipio_seed(id_uf, indice)
    tipo = TIPOS_EVENTO[rng.integers(0, len(TIPOS_EVENTO))]

    payload: dict = {
        "event_id": str(uuid.uuid4()),
        "event_type": tipo,
        "event_time": datetime.now(timezone.utc).isoformat(),
        "ano": int(rng.choice(config.ANOS_MEDICAO)),
        "sigla_uf": sigla,
        "id_municipio": id_municipio,
    }
    if tipo == "atualizacao_indicador":
        payload["indicador_alfabetizacao"] = round(float(np.clip(base + rng.normal(3, 6), 5, 99)), 1)
    elif tipo == "nova_medicao":
        payload["id_aluno"] = uuid.uuid4().hex[:16]
        payload["proficiencia_lp"] = round(float(rng.normal(760, 55)), 1)
        payload["rede"] = "municipal" if rng.random() < 0.8 else "estadual"
    else:
        payload["meta"] = round(float(np.clip(base + 20 + rng.normal(0, 3), 50, 100)), 1)
    return payload


def publicar(evento: dict) -> None:
    """Publica o evento na 'fila' local (equivale a kinesis.put_record)."""
    registro = {"partition_key": str(evento["id_municipio"]), "data": evento}
    destino = config.STREAM_QUEUE_DIR / f"{evento['event_id']}.json"
    destino.write_text(json.dumps(registro, ensure_ascii=False))


def run(n_eventos: int = 100, intervalo: float = 0.0) -> int:
    """Produz n_eventos na fila (intervalo em segundos entre eventos)."""
    config.ensure_dirs()
    rng = np.random.default_rng()
    for i in range(n_eventos):
        publicar(_gerar_evento(rng))
        if intervalo:
            time.sleep(intervalo)
    logger.info("%d eventos publicados na fila de streaming", n_eventos)
    return n_eventos


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Produtor de eventos (simula Kinesis)")
    parser.add_argument("--eventos", type=int, default=100)
    parser.add_argument("--intervalo", type=float, default=0.0)
    args = parser.parse_args()
    run(args.eventos, args.intervalo)
