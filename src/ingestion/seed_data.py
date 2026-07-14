"""Gerador de dados de amostra (modo seed / offline).

Quando não há acesso à internet (ou para demonstração reprodutível),
o pipeline gera dados sintéticos que seguem o MESMO SCHEMA das fontes
oficiais (Base dos Dados / INEP) e são calibrados com valores reais
divulgados publicamente:

- ICA nacional: 56,0% (2023), 59,2% (2024), 66,0% (2025);
- Metas nacionais: 60% (2024) ... 80% (2030);
- Melhores resultados 2024: CE 85,3%, GO 72,7%, MG 72,1%, ES 71,7%, PR 70,4%.

Os dados incluem, DE PROPÓSITO, problemas de qualidade (duplicidades,
nulos, chaves inválidas, valores fora de faixa) para exercitar as
validações da camada Silver — como ocorre com dados públicos reais.
"""
from __future__ import annotations

import hashlib

import numpy as np
import pandas as pd

from src import config

# (código_uf IBGE, sigla, nome, ICA 2023 aproximado)
UFS = [
    (12, "AC", "Acre", 45.0), (27, "AL", "Alagoas", 52.0),
    (16, "AP", "Amapá", 38.0), (13, "AM", "Amazonas", 44.0),
    (29, "BA", "Bahia", 47.0), (23, "CE", "Ceará", 81.0),
    (53, "DF", "Distrito Federal", 58.0), (32, "ES", "Espírito Santo", 66.0),
    (52, "GO", "Goiás", 67.0), (21, "MA", "Maranhão", 46.0),
    (51, "MT", "Mato Grosso", 56.0), (50, "MS", "Mato Grosso do Sul", 55.0),
    (31, "MG", "Minas Gerais", 67.0), (15, "PA", "Pará", 40.0),
    (25, "PB", "Paraíba", 55.0), (41, "PR", "Paraná", 65.0),
    (26, "PE", "Pernambuco", 53.0), (22, "PI", "Piauí", 58.0),
    (33, "RJ", "Rio de Janeiro", 52.0), (24, "RN", "Rio Grande do Norte", 50.0),
    (43, "RS", "Rio Grande do Sul", 57.0), (11, "RO", "Rondônia", 54.0),
    (14, "RR", "Roraima", 42.0), (42, "SC", "Santa Catarina", 63.0),
    (35, "SP", "São Paulo", 60.0), (28, "SE", "Sergipe", 48.0),
    (17, "TO", "Tocantins", 53.0),
]

# Crescimento anual médio observado no indicador (p.p.)
CRESCIMENTO_ANUAL = {2023: 0.0, 2024: 3.2, 2025: 6.5}

REDES = ["municipal", "estadual"]


def _rng() -> np.random.Generator:
    return np.random.default_rng(config.SEED_RANDOM_STATE)


def gerar_uf() -> pd.DataFrame:
    """Dimensão UF (diretório territorial)."""
    df = pd.DataFrame(
        [(c, s, n) for c, s, n, _ in UFS],
        columns=["id_uf", "sigla_uf", "nome_uf"],
    )
    # problema proposital: UF duplicada (simula reprocesso de carga)
    return pd.concat([df, df.iloc[[5]]], ignore_index=True)


def id_municipio_seed(id_uf: int, indice: int) -> int:
    """Código IBGE sintético DETERMINÍSTICO de 7 dígitos.

    O último dígito é derivado (não sorteado) para que qualquer
    componente — inclusive o produtor de streaming — reconstrua o
    mesmo id sem consultar a dimensão. Corrige o bug em que ~90%
    dos eventos referenciavam municípios inexistentes.
    """
    digito = (id_uf * 7 + indice * 3) % 10
    return int(f"{id_uf}{indice:04d}{digito}")


def gerar_municipio() -> pd.DataFrame:
    """Dimensão município com código IBGE de 7 dígitos (sintético)."""
    rows = []
    for id_uf, sigla, nome_uf, _ in UFS:
        for i in range(1, config.MUNICIPIOS_POR_UF + 1):
            id_municipio = id_municipio_seed(id_uf, i)
            rows.append((id_municipio, f"Município {sigla} {i:02d}", sigla))
    df = pd.DataFrame(rows, columns=["id_municipio", "nome_municipio", "sigla_uf"])
    # problemas propositais: nome nulo e sigla_uf inválida
    df.loc[3, "nome_municipio"] = None
    df.loc[10, "sigla_uf"] = "XX"
    return df


def _ica_municipio(base_uf: float, rng: np.random.Generator) -> float:
    """ICA municipal = valor da UF + dispersão local."""
    return float(np.clip(base_uf + rng.normal(0, 9), 5, 99))


def gerar_metas(municipios: pd.DataFrame) -> dict[str, pd.DataFrame]:
    """Metas Brasil, por UF e por município (progressão linear até 2030)."""
    anos_meta = sorted(config.META_BRASIL)

    meta_brasil = pd.DataFrame(
        {"ano": anos_meta, "meta": [config.META_BRASIL[a] for a in anos_meta]}
    )

    rows_uf, rows_mun = [], []
    rng = _rng()
    for id_uf, sigla, _, ica23 in UFS:
        # meta 2030 da UF: no mínimo 80%, UFs avançadas miram mais alto
        alvo_2030 = max(80.0, min(ica23 + 20, 95.0))
        for j, ano in enumerate(anos_meta):
            frac = (j + 1) / len(anos_meta)
            meta = round(ica23 + (alvo_2030 - ica23) * frac, 1)
            rows_uf.append((ano, sigla, meta))

    muns = municipios.dropna(subset=["nome_municipio"])
    base_por_uf = {s: b for _, s, _, b in UFS}
    for _, m in muns.iterrows():
        base = base_por_uf.get(m["sigla_uf"], 50.0) + rng.normal(0, 5)
        alvo = max(80.0, min(base + 22, 96.0))
        for j, ano in enumerate(anos_meta):
            frac = (j + 1) / len(anos_meta)
            rows_mun.append((ano, int(m["id_municipio"]), round(base + (alvo - base) * frac, 1)))

    meta_uf = pd.DataFrame(rows_uf, columns=["ano", "sigla_uf", "meta"])
    meta_mun = pd.DataFrame(rows_mun, columns=["ano", "id_municipio", "meta"])
    # problema proposital: meta duplicada e meta fora de faixa
    meta_mun = pd.concat([meta_mun, meta_mun.iloc[[0]]], ignore_index=True)
    meta_mun.loc[len(meta_mun)] = [2024, 9999999, 130.0]  # município inexistente
    return {"meta_brasil": meta_brasil, "meta_uf": meta_uf, "meta_municipio": meta_mun}


def gerar_alunos(municipios: pd.DataFrame) -> pd.DataFrame:
    """Microdados de alunos: proficiência na escala Saeb (corte = 743).

    A média municipal é calibrada para que o percentual de alunos com
    proficiência >= 743 reproduza o ICA esperado do município/ano.
    """
    rng = _rng()
    base_por_uf = {s: b for _, s, _, b in UFS}
    muns = municipios.dropna(subset=["nome_municipio"])
    muns = muns[muns["sigla_uf"].isin(base_por_uf)]

    from statistics import NormalDist

    frames = []
    corte = config.PONTO_CORTE_ALFABETIZACAO
    for ano in config.ANOS_MEDICAO:
        for _, m in muns.iterrows():
            ica = _ica_municipio(
                base_por_uf[m["sigla_uf"]] + CRESCIMENTO_ANUAL[ano], rng
            )
            n = config.ALUNOS_POR_MUNICIPIO_ANO
            sd = 55.0
            # média tal que P(X >= corte) = ica/100 sob Normal(mu, sd)
            mu = corte - NormalDist().inv_cdf(1 - ica / 100.0) * sd
            prof = rng.normal(mu, sd, n).round(1)
            id_mun = int(m["id_municipio"])
            ids = [
                hashlib.sha1(f"{ano}-{id_mun}-{k}".encode()).hexdigest()[:16]
                for k in range(n)
            ]
            frames.append(
                pd.DataFrame(
                    {
                        "ano": ano,
                        "id_aluno": ids,
                        "id_municipio": id_mun,
                        "sigla_uf": m["sigla_uf"],
                        "rede": rng.choice(REDES, n, p=[0.8, 0.2]),
                        "proficiencia_lp": prof,
                    }
                )
            )
    df = pd.concat(frames, ignore_index=True)

    # problemas propositais de qualidade (simulam microdados reais)
    dup = df.sample(50, random_state=config.SEED_RANDOM_STATE)       # duplicidades
    df = pd.concat([df, dup], ignore_index=True)
    df.loc[df.sample(30, random_state=1).index, "proficiencia_lp"] = None   # nulos
    df.loc[df.sample(10, random_state=2).index, "proficiencia_lp"] = -50.0  # fora de faixa
    df.loc[df.sample(8, random_state=3).index, "id_municipio"] = 1234567    # chave órfã
    return df


def gerar_todas() -> dict[str, pd.DataFrame]:
    """Gera as seis entidades do desafio no schema oficial."""
    uf = gerar_uf()
    municipio = gerar_municipio()
    metas = gerar_metas(municipio)
    alunos = gerar_alunos(municipio)
    return {
        "uf": uf,
        "municipio": municipio,
        **metas,
        "alunos": alunos,
    }
