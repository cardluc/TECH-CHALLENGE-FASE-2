"""Configurações centrais do pipeline.

Define caminhos do data lake local (espelho da estrutura S3),
constantes de negócio e parâmetros de execução.
"""
from __future__ import annotations

import os
from pathlib import Path

# ---------------------------------------------------------------------------
# Diretórios (espelham s3://<bucket>/bronze|silver|gold em ambiente local)
# ---------------------------------------------------------------------------
ROOT_DIR = Path(os.getenv("PIPELINE_ROOT", Path(__file__).resolve().parents[1]))
DATA_DIR = ROOT_DIR / "data"

BRONZE_DIR = DATA_DIR / "bronze"
SILVER_DIR = DATA_DIR / "silver"
GOLD_DIR = DATA_DIR / "gold"
MONITORING_DIR = DATA_DIR / "monitoring"
STREAM_QUEUE_DIR = DATA_DIR / "stream_queue"  # simula o Kinesis localmente

# ---------------------------------------------------------------------------
# Constantes de negócio (Compromisso Nacional Criança Alfabetizada / INEP)
# ---------------------------------------------------------------------------
# Ponto de corte na escala Saeb definido pela Pesquisa Alfabetiza Brasil (2023)
PONTO_CORTE_ALFABETIZACAO = 743.0

# Anos com medição do indicador disponíveis
ANOS_MEDICAO = [2023, 2024, 2025]

# Metas nacionais anuais do Compromisso (percentual de crianças alfabetizadas)
META_BRASIL = {
    2024: 60.0,
    2025: 64.0,
    2026: 67.0,
    2027: 71.0,
    2028: 74.0,
    2029: 77.0,
    2030: 80.0,
}

# ---------------------------------------------------------------------------
# Fontes de dados oficiais 
# ---------------------------------------------------------------------------
# Base dos Dados - dataset br_inep_avaliacao_alfabetizacao 
BASEDOSDADOS_ONE_CLICK = (
    "https://storage.googleapis.com/basedosdados-public/"
    "one-click-download/br_inep_avaliacao_alfabetizacao/{tabela}/{tabela}.csv.gz"
)
# INEP - planilha oficial de resultados e metas por município
INEP_RESULTADOS_METAS_XLSX = (
    "https://download.inep.gov.br/avaliacao_da_alfabetizacao/"
    "resultados_e_metas_municipios.xlsx"
)

# Entidades que o pipeline ingere em modo batch (nomes internos)
TABELAS_BATCH = [
    "uf",
    "municipio",
    "meta_brasil",
    "meta_uf",
    "meta_municipio",
    "alunos",
]

# Mapeamento nome interno -> nome oficial da tabela na Base dos Dados.
# As metas usam o prefixo "meta_alfabetizacao_" no dataset oficial.
TABELAS_FONTE = {
    "uf": "uf",
    "municipio": "municipio",
    "meta_brasil": "meta_alfabetizacao_brasil",
    "meta_uf": "meta_alfabetizacao_uf",
    "meta_municipio": "meta_alfabetizacao_municipio",
    "alunos": "alunos",
}

# ---------------------------------------------------------------------------
# Parâmetros de execução
# ---------------------------------------------------------------------------
SEED_RANDOM_STATE = 42          # reprodutibilidade do modo seed
ALUNOS_POR_MUNICIPIO_ANO = 150  # volume do microdado sintético
MUNICIPIOS_POR_UF = 8           # municípios gerados por UF no modo seed


def ensure_dirs() -> None:
    """Cria a estrutura de diretórios do data lake local."""
    for d in (BRONZE_DIR, SILVER_DIR, GOLD_DIR, MONITORING_DIR, STREAM_QUEUE_DIR):
        d.mkdir(parents=True, exist_ok=True)
