"""Regras de qualidade de dados (governança).

Implementa as quatro famílias de validação exigidas:
1. verificação de duplicidade;
2. detecção de valores ausentes;
3. validação de chaves de relacionamento (integridade referencial);
4. consistência entre tabelas.

Cada regra produz um resultado `ok`/`alerta`/`erro`. Erros críticos
bloqueiam a promoção do dado para a camada seguinte (fail-fast),
e o relatório completo é persistido em data/monitoring/.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone

import pandas as pd

from src import config
from src.utils.logging_utils import get_logger

logger = get_logger("quality")


def _resultado(regra: str, entidade: str, status: str, detalhe: str) -> dict:
    return {"regra": regra, "entidade": entidade, "status": status, "detalhe": detalhe}


# ---------------------------------------------------------------------------
# Famílias de regras
# ---------------------------------------------------------------------------
def checar_duplicidade(df: pd.DataFrame, entidade: str, chave: list[str]) -> dict:
    n = int(df.duplicated(subset=chave).sum())
    status = "ok" if n == 0 else "erro"
    return _resultado("duplicidade", entidade, status, f"{n} duplicata(s) na chave {chave}")


def checar_ausentes(df: pd.DataFrame, entidade: str, colunas: list[str], tolerancia: float = 0.0) -> dict:
    taxas = {c: float(df[c].isna().mean()) for c in colunas if c in df.columns}
    pior = max(taxas.values()) if taxas else 0.0
    status = "ok" if pior <= tolerancia else "erro"
    return _resultado("valores_ausentes", entidade, status, f"taxas de nulos: {taxas}")


def checar_chave_relacionamento(
    filha: pd.DataFrame, entidade: str, coluna: str, dominio: set
) -> dict:
    orfaos = int((~filha[coluna].isin(dominio)).sum())
    status = "ok" if orfaos == 0 else "erro"
    return _resultado("chave_relacionamento", entidade, status, f"{orfaos} chave(s) órfã(s) em {coluna}")


def checar_faixa(df: pd.DataFrame, entidade: str, coluna: str, minimo: float, maximo: float) -> dict:
    serie = pd.to_numeric(df[coluna], errors="coerce")
    fora = int(((serie < minimo) | (serie > maximo)).sum())
    status = "ok" if fora == 0 else "erro"
    return _resultado("faixa_valores", entidade, status, f"{fora} valor(es) fora de [{minimo}, {maximo}] em {coluna}")


def checar_consistencia_entre_tabelas(tabelas: dict[str, pd.DataFrame]) -> list[dict]:
    """Consistências cruzadas entre entidades."""
    resultados = []

    # todo município com meta deve existir na dimensão município
    metas = set(tabelas["meta_municipio"]["id_municipio"])
    dim = set(tabelas["municipio"]["id_municipio"])
    faltantes = len(metas - dim)
    resultados.append(
        _resultado(
            "consistencia_tabelas", "meta_municipio x municipio",
            "ok" if faltantes == 0 else "erro",
            f"{faltantes} município(s) com meta sem cadastro na dimensão",
        )
    )

    # toda UF presente em alunos deve existir na dimensão UF
    ufs_alunos = set(tabelas["alunos"]["sigla_uf"])
    ufs_dim = set(tabelas["uf"]["sigla_uf"])
    sobra = len(ufs_alunos - ufs_dim)
    resultados.append(
        _resultado(
            "consistencia_tabelas", "alunos x uf",
            "ok" if sobra == 0 else "erro",
            f"{sobra} sigla(s) de UF em alunos sem correspondência na dimensão",
        )
    )

    # anos de medição em alunos devem estar no calendário esperado
    anos = set(tabelas["alunos"]["ano"]) - set(config.ANOS_MEDICAO)
    resultados.append(
        _resultado(
            "consistencia_tabelas", "alunos.ano",
            "ok" if not anos else "alerta",
            f"anos fora do calendário oficial: {sorted(anos) or 'nenhum'}",
        )
    )
    return resultados


# ---------------------------------------------------------------------------
# Suites de validação
# ---------------------------------------------------------------------------
def validar_silver(tabelas: dict[str, pd.DataFrame]) -> dict:
    """Valida as tabelas tratadas ANTES da gravação na Silver."""
    r: list[dict] = []

    r.append(checar_duplicidade(tabelas["uf"], "uf", ["sigla_uf"]))
    r.append(checar_duplicidade(tabelas["municipio"], "municipio", ["id_municipio"]))
    r.append(checar_duplicidade(tabelas["meta_municipio"], "meta_municipio", ["ano", "id_municipio"]))
    r.append(checar_duplicidade(tabelas["alunos"], "alunos", ["ano", "id_aluno"]))

    r.append(checar_ausentes(tabelas["municipio"], "municipio", ["id_municipio", "sigla_uf"]))
    r.append(checar_ausentes(tabelas["alunos"], "alunos", ["proficiencia_lp", "id_municipio"]))
    r.append(checar_ausentes(tabelas["meta_municipio"], "meta_municipio", ["meta"]))

    dim_mun = set(tabelas["municipio"]["id_municipio"])
    dim_uf = set(tabelas["uf"]["sigla_uf"])
    r.append(checar_chave_relacionamento(tabelas["alunos"], "alunos", "id_municipio", dim_mun))
    r.append(checar_chave_relacionamento(tabelas["meta_municipio"], "meta_municipio", "id_municipio", dim_mun))
    r.append(checar_chave_relacionamento(tabelas["municipio"], "municipio", "sigla_uf", dim_uf))

    r.append(checar_faixa(tabelas["alunos"], "alunos", "proficiencia_lp", 250, 1250))
    r.append(checar_faixa(tabelas["meta_municipio"], "meta_municipio", "meta", 0.1, 100))

    r.extend(checar_consistencia_entre_tabelas(tabelas))
    return _consolidar("silver", r)


def _consolidar(camada: str, resultados: list[dict]) -> dict:
    erros = [x for x in resultados if x["status"] == "erro"]
    relatorio = {
        "camada": camada,
        "executado_em": datetime.now(timezone.utc).isoformat(),
        "total_regras": len(resultados),
        "aprovadas": sum(1 for x in resultados if x["status"] == "ok"),
        "alertas": sum(1 for x in resultados if x["status"] == "alerta"),
        "erros_criticos": [f"{e['entidade']}: {e['detalhe']}" for e in erros],
        "resultados": resultados,
    }
    config.MONITORING_DIR.mkdir(parents=True, exist_ok=True)
    destino = (
        config.MONITORING_DIR
        / f"quality_{camada}_{datetime.now(timezone.utc):%Y%m%d_%H%M%S}.json"
    )
    destino.write_text(json.dumps(relatorio, ensure_ascii=False, indent=2))
    nivel = logger.error if erros else logger.info
    nivel(
        "Qualidade [%s]: %d/%d regras aprovadas, %d erro(s) crítico(s)",
        camada, relatorio["aprovadas"], relatorio["total_regras"], len(erros),
    )
    return relatorio
