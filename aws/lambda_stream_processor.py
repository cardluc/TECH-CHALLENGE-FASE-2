"""Lambda consumidora do Kinesis -> S3 Bronze (micro-batch).

Versão cloud de src/ingestion/streaming_consumer.py.
Disparada pelo event source mapping do Kinesis (batch_size=200,
janela de 60s), agrupa eventos por tipo e grava JSON Lines em
s3://<bucket>/bronze/eventos/<tipo>/event_date=YYYY-MM-DD/.
"""
from __future__ import annotations

import base64
import json
import os
import uuid
from collections import defaultdict
from datetime import datetime, timezone

import boto3

s3 = boto3.client("s3")
BUCKET = os.environ["BUCKET"]


def handler(event, _context):
    grupos: dict[str, list[dict]] = defaultdict(list)

    for record in event.get("Records", []):
        payload = json.loads(base64.b64decode(record["kinesis"]["data"]))
        payload["_ingested_at"] = datetime.now(timezone.utc).isoformat()
        payload["_source"] = "streaming"
        grupos[payload.get("event_type", "desconhecido")].append(payload)

    agora = datetime.now(timezone.utc)
    gravados = 0
    for tipo, eventos in grupos.items():
        chave = (
            f"bronze/eventos/{tipo}/event_date={agora:%Y-%m-%d}/"
            f"batch_{agora:%H%M%S}_{uuid.uuid4().hex[:8]}.jsonl"
        )
        corpo = "\n".join(json.dumps(e, ensure_ascii=False) for e in eventos)
        s3.put_object(Bucket=BUCKET, Key=chave, Body=corpo.encode("utf-8"))
        gravados += len(eventos)

    # métrica simples via log estruturado (vira metric filter no CloudWatch)
    print(json.dumps({"metric": "eventos_gravados", "valor": gravados}))
    return {"eventos_gravados": gravados}
