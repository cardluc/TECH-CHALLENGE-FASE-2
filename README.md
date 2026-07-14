# Pipeline Híbrido para Análise da Alfabetização no Brasil

> Tech Challenge — Fase 2 | Pipeline de dados Batch + Streaming com Arquitetura Medalhão na AWS


## 1. Contexto do Problema

A alfabetização na infância é um dos pilares do desenvolvimento educacional, social e econômico de um país. O **Compromisso Nacional Criança Alfabetizada** mobiliza União, estados, Distrito Federal e municípios para garantir que todas as crianças brasileiras estejam alfabetizadas até o final do **2º ano do ensino fundamental**.

Para dar régua e medida a essa política, o INEP realizou em 2023 a **Pesquisa Alfabetiza Brasil**, que definiu o **ponto de corte de 743 pontos na escala de proficiência do Saeb**: a partir desse patamar, uma criança é considerada alfabetizada. Nasce daí o **Indicador Criança Alfabetizada (ICA)** — o percentual de estudantes que atingem esse nível.

Os números mostram o tamanho do desafio e do avanço recente:

| Ano  | ICA nacional | Meta |
|------|--------------|------|
| 2023 | 56,0%        | —    |
| 2024 | 59,2%        | 60%  |
| 2025 | 66,0%        | 64%  |
| 2030 | (objetivo)   | 80%+ |

Compreender **o que** influencia a alfabetização exige integrar fontes heterogêneas — metas nacionais, estaduais e municipais, dados territoriais, microdados de alunos — e é exatamente isso que este pipeline entrega: uma base analítica confiável, escalável e barata de operar, pronta para dashboards, análises estatísticas e machine learning.

**Fonte primária:** dataset [`br_inep_avaliacao_alfabetizacao`](https://basedosdados.org/dataset/073a39d4-89cf-4068-b1e8-34ed0d9c0b72) (INEP, via plataforma Base dos Dados).

## 2. Arquitetura Proposta

### 2.1 Visão geral

O pipeline é **híbrido**: cargas **batch** (históricas e periódicas) convivem com ingestão **streaming** (atualizações de indicadores e novas medições em tempo quase real), ambas convergindo para um data lake em **Arquitetura Medalhão**.

Esse desenho corresponde à **Arquitetura Lambda** (camada batch para o histórico completo e preciso + camada speed para dados recentes). Para a plataforma de eventos, adotamos o **Kinesis Data Streams** — equivalente gerenciado do Apache Kafka na AWS: mesmos conceitos de produtores, consumidores, partições e checkpoint/offset, sem a operação de um cluster próprio.

```mermaid
flowchart LR
    subgraph Fontes
        BD["Base dos Dados<br/>(INEP)"]
        EV["Eventos: novas medições,<br/>atualização de metas/indicadores"]
    end

    subgraph Ingestão
        GB["Glue Job<br/>ingestão batch<br/>(EventBridge diário)"]
        KS["Kinesis Data Stream<br/>(on-demand)"]
        LB["Lambda<br/>stream processor<br/>(micro-batch)"]
    end

    subgraph "Data Lake S3 — Arquitetura Medalhão"
        BR["BRONZE<br/>dado bruto, histórico<br/>particionado por data"]
        SV["SILVER<br/>limpo, padronizado,<br/>integrado, validado"]
        GD["GOLD<br/>datasets analíticos<br/>Parquet particionado"]
    end

    subgraph Consumo
        AT["Athena<br/>(SQL)"]
        DS["Dashboards"]
        ML["Modelos de ML"]
    end

    QA["Qualidade de dados<br/>(fail-fast)"]
    MON["CloudWatch + SNS<br/>alarmes e métricas"]

    BD --> GB --> BR
    EV --> KS --> LB --> BR
    BR -->|"Glue Job<br/>bronze_to_silver"| SV
    SV -->|"Glue Job<br/>silver_to_gold"| GD
    QA -.->|bloqueia promoção| SV
    GD --> AT --> DS
    GD --> ML
    MON -.-> GB & LB & KS
```

### 2.2 Fluxo de dados

1. **Batch (diário, 06:00 UTC):** EventBridge/Glue Trigger dispara o job de ingestão, que baixa as seis entidades (UF, Município, Meta Brasil, Meta UF, Meta Município, Alunos) e as grava **brutas** na Bronze, particionadas por `ingestion_date`;
2. **Streaming (contínuo):** sistemas estaduais/municipais publicam eventos no Kinesis; a Lambda consome em micro-batches (200 eventos ou 60 s) e grava na Bronze em `bronze/eventos/<tipo>/event_date=...`. Semântica de cada tipo: `nova_medicao` → upsert no fato de alunos; `atualizacao_meta` → upsert em metas por `ano+município` (vale a mais recente); `atualizacao_indicador` → mantido na Bronze apenas para auditoria — o indicador é **sempre recalculado** a partir dos microdados (fonte da verdade);
3. **Bronze → Silver:** deduplicação, tratamento de nulos, padronização de nomes/tipos, faixas válidas, normalização de chaves e **integração das bases** (dimensões territoriais + metas + fato de alunos + eventos de streaming). As **regras de qualidade rodam antes da gravação**: erro crítico bloqueia a promoção (fail-fast);
4. **Silver → Gold:** agregações analíticas — indicador por município e por UF, comparação metas × resultados, evolução temporal e features para ML — gravadas em Parquet **particionado por ano**;
5. **Consumo:** ao término do job Silver → Gold, um trigger condicional executa o Glue Crawler, que cataloga a Gold automaticamente; o Athena a expõe via SQL para dashboards (QuickSight/Metabase), análises estatísticas e treinamento de modelos.

### 2.3 Camadas do Medalhão

| Camada | Conteúdo | Regras |
|--------|----------|--------|
| **Bronze** | Dado bruto conforme extraído + metadados técnicos (`_ingested_at`, `_source`, `_ingestion_id`) | Nenhuma transformação; modelo **snapshot**: cada carga grava a tabela completa, o processamento usa o snapshot mais recente (por `_ingested_at`) e os anteriores ficam armazenados para auditoria/reprocessamento |
| **Silver** | Entidades limpas, tipadas e integradas | Deduplicação, nulos, faixas, chaves, consistência entre tabelas; qualidade fail-fast |
| **Gold** | `gold_indicador_municipio`, `gold_indicador_uf`, `gold_evolucao_brasil`, `gold_ml_features` | Prontas para BI/estatística/ML; Parquet particionado por `ano` |

## 3. Tecnologias Utilizadas e Justificativas

| Componente | Tecnologia | Justificativa |
|------------|-----------|---------------|
| Data lake | **S3** | Custo baixíssimo por GB, durabilidade 11 9s, integração nativa com todo o ecossistema analítico |
| Ingestão batch | **Glue Jobs + Triggers** | Serverless (paga por DPU-hora usada), job bookmarks processam só dados novos, orquestração condicional embutida |
| Ingestão streaming | **Kinesis Data Streams (on-demand)** | Sem shards provisionados ociosos; escala automática; ideal para volume irregular de eventos educacionais |
| Consumo do stream | **Lambda** | Micro-batching nativo (batch_size + janela), custo por invocação, zero servidores |
| Transformações | **PySpark (Glue) / pandas (local)** | A versão local (pandas) é a **implementação de referência**, com o conjunto completo de regras; os jobs Glue replicam as regras de negócio principais em Spark para escala. Divergências conhecidas estão documentadas no código |
| Catálogo/SQL | **Glue Data Catalog + Athena** | Serverless, paga por TB lido — perfeito p/ consulta esporádica de analistas |
| Formato | **Parquet + particionamento hive** | Colunar + compressão ≈ 90% menos bytes lidos vs CSV; partições por ano eliminam full-scan |
| IaC | **Terraform** | Infra reproduzível, revisável em PR, com tags de custo padronizadas |
| Observabilidade | **CloudWatch + SNS** | Alarmes de erro/latência/volume com alerta por e-mail sem ferramenta extra |

## 4. Decisões Arquiteturais (trade-offs)

**Batch vs Streaming.** Metas e dimensões territoriais mudam raramente → batch diário é suficiente e muito mais barato. Medições e revisões de indicador se beneficiam de atualização rápida no ano de aplicação das avaliações → streaming. A arquitetura híbrida usa cada modalidade onde ela paga o próprio custo: streaming de tudo dobraria a complexidade sem valor analítico; batch de tudo atrasaria em até 24 h a visão de resultados no período crítico.

**Data lake vs Data warehouse.** Optamos por **lakehouse** (S3 + Parquet + Athena) em vez de um warehouse dedicado (Redshift). O padrão de consumo é analítico e esporádico — pesquisadores e gestores consultando indicadores — não milhares de queries concorrentes de baixa latência. O lake elimina o custo fixo de cluster (Redshift ≥ ~USD 180/mês) e mantém os dados em formato aberto, consumível por Spark, pandas, Athena e SageMaker sem cópia. Se o consumo crescer, a Gold pode ser espelhada para um warehouse sem retrabalho nas camadas anteriores.

**Custo vs Performance.** Priorizamos custo com salvaguardas de performance: Glue com 2 workers G.1X (escala vertical só se o SLA de 30 min for violado), Kinesis on-demand (sem tuning de shards), partições por ano na Gold (a query típica filtra ano → lê 1/3 dos dados). O trade-off aceito: jobs batch levam minutos, não segundos — irrelevante para relatórios diários.

**Fail-fast na qualidade.** Erro crítico de qualidade **para o pipeline** antes de contaminar a Silver. Trade-off: um dado atrasado é melhor que um dado errado subsidiando política pública.

## 5. Regras de Qualidade de Dados

Implementadas em `src/quality/checks.py` e executadas antes da promoção à Silver (15 regras, 4 famílias):

1. **Duplicidade** — chaves naturais (`sigla_uf`, `id_municipio`, `ano+id_aluno`, `ano+id_municipio`);
2. **Valores ausentes** — colunas críticas com tolerância zero pós-tratamento;
3. **Chaves de relacionamento** — integridade referencial alunos→município, meta→município, município→UF;
4. **Consistência entre tabelas** — metas sem cadastro na dimensão, UFs órfãs, calendário de medições; faixas válidas (proficiência 250–1250, metas 0–100%).

Cada execução persiste um relatório JSON auditável em `data/monitoring/` (localmente) / CloudWatch (nuvem). O seed inclui **problemas propositais** (duplicatas, nulos, chaves órfãs, valores impossíveis) para demonstrar as regras em ação.

## 6. Monitoramento e Observabilidade

- **Falhas de ingestão:** alarme sobre `Errors` da Lambda + regra EventBridge para Glue `FAILED/TIMEOUT` → SNS → e-mail;
- **Latência do pipeline:** alarme sobre `IteratorAge` do Kinesis (eventos parados > 10 min);
- **Volume processado:** métricas por etapa (linhas, duração, falhas) persistidas como JSON local / métricas customizadas CloudWatch;
- **Alertas de erro:** tópico SNS único (`alfabetizacao-pipeline-alertas`) centraliza tudo.

## 7. FinOps — Otimização de Custos

Decisões que reduzem custo operacional:

- **Parquet colunar + particionamento por ano** na Silver/Gold: consultas típicas leem ~10% dos bytes de um CSV equivalente;
- **Athena com limite físico de 1 GB varrido/query** (workgroup): protege contra `SELECT *` acidental;
- **Kinesis on-demand e Lambda**: custo proporcional ao uso; zero recursos ociosos;
- **Glue com 2 workers e timeout de 30 min**: sem jobs zumbis (job bookmarks habilitados como salvaguarda; o controle efetivo de reprocessamento vem do modelo snapshot da Bronze);
- **Lifecycle S3**: Bronze → Standard-IA (30 d) → Glacier (90 d); resultados do Athena expiram em 7 dias;
- **AWS Budgets** com alertas em 80% (previsto) e 100% (real) + **tags de alocação** (`Projeto`, `CentroCusto`) em todos os recursos.

**Estimativa mensal (volume atual, região us-east-1):**

| Serviço | Dimensionamento | Custo estimado |
|---------|-----------------|----------------|
| S3 (~5 GB c/ lifecycle) | Bronze+Silver+Gold | ~USD 0,15 |
| Glue (3 jobs × 5 min × 2 DPU × 30 d) | batch diário | ~USD 6,60 |
| Kinesis on-demand | ~100 mil eventos/mês | ~USD 0,05 |
| Lambda | ~15 mil invocações | ~USD 0,01 |
| Athena (50 queries × 100 MB) | consumo analítico | ~USD 0,03 |
| CloudWatch/SNS/Budgets | alarmes básicos | ~USD 1,00 |
| **Total** | | **~USD 8/mês** |

## 8. Aplicação em IA

A camada Gold — em especial `gold_ml_features` — foi desenhada para servir diretamente a modelos:

- **Predição de alfabetização por município:** a tabela `gold_ml_features` foi desenhada **sem vazamento de dados**: o alvo (`target_atingiu_meta`) refere-se ao ano da linha, e todas as features usam apenas informação disponível antes dele — `ica_ano_anterior`, `delta_ica_anterior`, `pct_rede_municipal_anterior` — mais a `meta_do_ano` (pactuada com antecedência) e a `distancia_meta_partida`. O ICA, o gap e o atingimento do próprio ano ficam de fora das features por derivarem o alvo. Cenário: no início do ano letivo, classificadores (ex.: gradient boosting) sinalizam municípios em risco de não atingir a meta, habilitando intervenção pedagógica antes da avaliação;
- **Análise de desigualdade educacional:** clusterização (k-means/HDBSCAN) sobre indicador, evolução e contexto territorial revela **clusters de vulnerabilidade educacional** — grupos de municípios que estagnaram apesar do avanço nacional;
- **Políticas públicas baseadas em evidências:** com o enriquecimento opcional (Censo Escolar, IBGE/PNAD, Atlas do Desenvolvimento Humano, CadÚnico, FUNDEB), modelos causais/econométricos podem estimar o efeito de infraestrutura escolar e financiamento sobre o ICA, priorizando investimento onde o retorno educacional por real aplicado é maior.

## 9. Estrutura do Repositório

```
tech-challenge-fase2/
├── README.md
├── requirements.txt
├── pipelines/
│   └── run_pipeline.py            # orquestrador local end-to-end
├── src/
│   ├── config.py                  # caminhos, constantes de negócio, fontes
│   ├── ingestion/
│   │   ├── batch_ingest.py        # ingestão batch -> Bronze
│   │   ├── streaming_producer.py  # produtor de eventos (simula Kinesis)
│   │   ├── streaming_consumer.py  # consumidor micro-batch -> Bronze
│   │   └── seed_data.py           # dados sintéticos no schema real (offline)
│   ├── transform/
│   │   ├── bronze_to_silver.py    # limpeza + integração + qualidade
│   │   └── silver_to_gold.py      # datasets analíticos
│   ├── quality/checks.py          # 15 regras de qualidade (4 famílias)
│   ├── monitoring/metrics.py      # métricas por etapa (JSON/CloudWatch)
│   └── utils/logging_utils.py
├── aws/
│   ├── lambda_stream_processor.py # Lambda Kinesis -> S3 Bronze
│   └── glue_jobs/                 # jobs PySpark (versões cloud)
├── infra/terraform/               # IaC completa (S3, Kinesis, Lambda, Glue,
│                                  #  Athena, CloudWatch, SNS, Budgets)
└── data/                          # data lake local (gerado em runtime)
    ├── bronze/  silver/  gold/  monitoring/  stream_queue/
```

## 10. Como Executar

### Localmente (demonstração)

```bash
pip install -r requirements.txt

# pipeline completo: batch + streaming + bronze->silver->gold
python -m pipelines.run_pipeline --source seed --eventos 150

# com acesso à internet, usando a Base dos Dados:
python -m pipelines.run_pipeline --source basedosdados
```

> **Modo seed:** gera dados sintéticos reprodutíveis no **mesmo schema** das fontes oficiais, calibrados com os valores reais divulgados pelo INEP/MEC (ICA 56% em 2023, 59,2% em 2024, 66% em 2025; CE liderando com 85%+). **Proveniência:** o dataset da Base dos Dados cobre 2023–2024; o valor de 2025 vem da divulgação oficial do MEC (mar/2026) e, no seed, é representado sinteticamente — todos os registros do modo seed são sintéticos, independentemente do ano. Inclui problemas de qualidade propositais para demonstrar as validações. Etapas individuais: `python -m src.ingestion.batch_ingest`, `python -m src.ingestion.streaming_producer --eventos 100`, `python -m src.ingestion.streaming_consumer`, `python -m src.transform.bronze_to_silver`, `python -m src.transform.silver_to_gold`.

### Na AWS

**Simulação sem conta AWS (recomendado para avaliação):** o provider em `infra/terraform/main.tf` está configurado com flags `skip_*` que permitem planejar a infraestrutura sem credenciais reais:

```bash
cd infra/terraform
terraform init
terraform plan -var="email_alertas=seu-email@dominio.com"
# resultado: "Plan: 31 to add, 0 to change, 0 to destroy"
```

O `plan` lista os 31 recursos que seriam provisionados (data lake S3 com lifecycle, Kinesis, Lambda, jobs Glue com agendamento diário, crawler, workgroup Athena, alarmes CloudWatch/SNS e budget) — sem criar nada e sem custo.

**Deploy real:** remova as três flags `skip_*` do `main.tf`, configure credenciais válidas (`aws configure`) e rode `terraform apply` com os mesmos argumentos. Confirme a subscrição SNS no e-mail para receber alertas.

## 11. Fluxo de Trabalho com Git

O desenvolvimento seguiu commits incrementais por funcionalidade (histórico neste repositório):
estrutura inicial → ingestão batch e streaming → camada silver e qualidade → camada gold e orquestrador → infraestrutura como código → documentação.
Para trabalho em grupo, recomenda-se: branch `feature/<nome>` por funcionalidade → PR para `develop` com revisão de pelo menos 1 colega → merge em `main` a cada entrega estável.

---

*Projeto acadêmico — os dados do modo seed são sintéticos e calibrados com estatísticas públicas divulgadas pelo INEP/MEC. O pipeline está preparado para consumir os dados reais da plataforma Base dos Dados via `--source basedosdados` (sujeito à disponibilidade dos links de download direto da plataforma).*
