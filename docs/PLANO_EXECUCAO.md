# Plano de Execução - Desafio Técnico Engenheiro de Dados Sênior

## SiCooperative LTDA - Vertical de Associação e Contas

**Autor:** Axel Patrick Chepanski Gonzaga  
**Data:** 15/01/2026  
**Versão:** 2.0 (Revisado)

---

## Documento de Referência (Core do Projeto)

> **IMPORTANTE:** Todo o desenvolvimento deste projeto é baseado no documento oficial do desafio técnico.

📄 **Documento do Desafio:** [`docs/Desafio Técnico – Engenheiro de Dad.txt`](./Desafio%20Técnico%20–%20Engenheiro%20de%20Dad.txt)

Este documento contém:
- **Contexto:** Modernização da arquitetura de dados da SiCooperative LTDA
- **Objetivo:** Pipeline de ingestão, transformação e disponibilização de dados
- **Tarefas Obrigatórias:** 5 blocos de requisitos técnicos
- **Bônus:** Dashboard e versionamento de dados
- **Critérios de Entrega:** README, decisões técnicas, instruções, limitações
- **Avaliação de Soft Skills:** 9 competências comportamentais

### Requisitos Extraídos do Documento

| Seção | Requisito | Referência |
|-------|-----------|------------|
| 1. Modelagem | Tabelas Associado, Conta, Movimentação | Linha 14-20 |
| 1. Modelagem | PostgreSQL + MongoDB | Linha 16, 19 |
| 2. Pipeline ETL | PySpark/Databricks | Linha 21-26 |
| 2. Pipeline ETL | Ler SQL + MongoDB | Linha 23 |
| 2. Pipeline ETL | CSV parametrizável + Parquet/Delta | Linha 25-26 |
| 3. Qualidade | Validações, anonimização, logs | Linha 27-30 |
| 4. Documentação | README + visão analítica | Linha 31-33 |
| 5. Automação | Testes + Docker + script automático | Linha 35-39 |
| Bônus | Dashboard + versionamento | Linha 40-42 |

---

## Sumário

1. [Inventário Completo do Projeto](#1-inventário-completo-do-projeto)
2. [Análise Detalhada de Cada Arquivo](#2-análise-detalhada-de-cada-arquivo)
3. [Gap Analysis - Requisitos vs Implementação](#3-gap-analysis---requisitos-vs-implementação)
4. [Plano de Execução Detalhado](#4-plano-de-execução-detalhado)
5. [Cronograma de Tarefas](#5-cronograma-de-tarefas)
6. [Checklist de Entrega](#6-checklist-de-entrega)

---

## 1. Inventário Completo do Projeto

### 1.1 Estrutura de Arquivos Atual

```
desafio_tecnico_vac/
│
├── .github/
│   └── workflows/
│       └── lint.yml                    ✅ IMPLEMENTADO (36 linhas)
│
├── .gitignore                          ✅ IMPLEMENTADO (60 linhas)
├── .python-version                     ✅ IMPLEMENTADO
│
├── config.py                           ❌ VAZIO (placeholder)
│
├── data_generator/
│   ├── __init__.py                     ✅ EXISTE
│   └── generate_data.py                ✅ IMPLEMENTADO (321 linhas)
│
├── data_lake/                          ✅ DADOS GERADOS
│   ├── delivery/
│   │   └── relatorio_final/            ✅ CSV gerado
│   ├── gold/
│   │   └── analitico_transacoes/       ✅ Parquet gerado
│   └── silver/
│       └── movimentacoes/              ✅ Parquet particionado por tipo_conta
│           ├── tipo_conta=Corrente/
│           ├── tipo_conta=Investimento/
│           └── tipo_conta=Poupanca/
│
├── docker-compose.yml                  ✅ IMPLEMENTADO (50 linhas)
│                                       - PostgreSQL 13 (porta 5433)
│                                       - MongoDB 5.0 (porta 27018)
│
├── docs/
│   ├── Case + Softskills...docx        📄 Documento do desafio
│   ├── Desafio Técnico...txt           📄 Documento do desafio
│   └── PLANO_EXECUCAO.md               📄 Este documento
│
├── etl/
│   ├── __init__.py                     ✅ EXISTE
│   ├── jobs/
│   │   ├── __init__.py                 ✅ EXISTE
│   │   ├── ingestion.py                ❌ VAZIO (placeholder)
│   │   ├── pipeline.py                 ✅ IMPLEMENTADO (307 linhas)
│   │   └── transformation.py           ❌ VAZIO (placeholder)
│   ├── tests/
│   │   ├── __init__.py                 ✅ EXISTE
│   │   ├── test_anonymization.py       ❌ VAZIO (placeholder)
│   │   ├── test_pipeline.py            ✅ IMPLEMENTADO (96 linhas)
│   │   └── test_transformation.py      ❌ VAZIO (placeholder)
│   └── utils/
│       ├── __init__.py                 ✅ EXISTE
│       ├── connections.py              ❌ VAZIO (placeholder)
│       ├── logging.py                  ❌ VAZIO (placeholder)
│       └── quality.py                  ❌ VAZIO (placeholder)
│
├── hadoop_v3/
│   └── bin/
│       ├── hadoop.dll                  ✅ EXISTE (dependência Windows)
│       └── winutils.exe                ✅ EXISTE (dependência Windows)
│
├── Makefile                            ✅ IMPLEMENTADO (29 linhas)
│
├── notebooks/
│   ├── .gitkeep                        ✅ EXISTE
│   └── dashboard.py                    ❌ VAZIO (placeholder)
│
├── pyproject.toml                      ✅ IMPLEMENTADO (104 linhas)
│                                       - delta-spark já nas dependências!
│
├── rdbms_scripts/
│   ├── DDL.sql                         ✅ IMPLEMENTADO (52 linhas)
│   ├── DML.sql                         ✅ IMPLEMENTADO (68 linhas)
│   └── DQL.sql                         ✅ IMPLEMENTADO (139 linhas)
│
├── README.md                           ✅ IMPLEMENTADO (631 linhas)
│
├── run_pipeline.sh                     ❌ VAZIO (placeholder)
│
├── scripts/
│   ├── check.ps1                       ✅ IMPLEMENTADO (21 linhas)
│   ├── format.ps1                      ✅ IMPLEMENTADO (22 linhas)
│   ├── lint.ps1                        ✅ IMPLEMENTADO (22 linhas)
│   └── test.ps1                        ✅ IMPLEMENTADO (37 linhas)
│
└── uv.lock                             ✅ EXISTE
```

### 1.2 Resumo de Status

| Categoria | Implementados | Vazios/Placeholders | Total |
|-----------|---------------|---------------------|-------|
| Scripts Python | 3 | 8 | 11 |
| Scripts SQL | 3 | 0 | 3 |
| Scripts PowerShell | 4 | 0 | 4 |
| Configuração | 6 | 1 | 7 |
| Testes | 1 | 2 | 3 |
| **TOTAL** | **17** | **11** | **28** |

---

## 2. Análise Detalhada de Cada Arquivo

### 2.1 Arquivos IMPLEMENTADOS

#### `docker-compose.yml` - Infraestrutura
```yaml
Serviços configurados:
├── postgres (PostgreSQL 13-alpine)
│   ├── Porta: 5433:5432
│   ├── User: admin
│   ├── Password: password123
│   ├── Database: sicoop_db
│   ├── Volume: postgres_data
│   └── Healthcheck: pg_isready
│
└── mongo (MongoDB 5.0)
    ├── Porta: 27018:27017
    ├── User: admin
    ├── Password: password123
    ├── Volume: mongo_data
    └── Healthcheck: mongosh ping
```
**Status:** ✅ Completo e funcional

---

#### `data_generator/generate_data.py` - Geração de Dados
```python
Funções implementadas:
├── get_postgres_connection()     # Conexão PostgreSQL
├── get_mongo_collection()        # Conexão MongoDB (sicoop_logs.interacoes)
├── create_tables(conn)           # DDL: associados, contas, movimentacoes
├── generate_postgres_data()      # Gera 50 associados, ~75 contas, ~900 movimentações
│   └── Inclui 5% de dados sujos (Crédito negativo)
└── generate_mongo_data()         # Gera 200 logs de interação
    └── Campos: usuario_cpf, acao, plataforma, timestamp, detalhes
```
**Status:** ✅ Completo - Gera dados em AMBAS as fontes (PostgreSQL E MongoDB)

---

#### `etl/jobs/pipeline.py` - Pipeline ETL Principal
```python
Funções implementadas:
├── setup_windows_environment()   # Configura HADOOP_HOME, winutils, hadoop.dll
├── get_spark_session()           # SparkSession com drivers PostgreSQL e MongoDB
│   └── Pacotes: postgresql:42.6.0, mongo-spark-connector_2.12:10.2.1
├── extract_relational_data()     # Lê 3 tabelas do PostgreSQL
├── transform_silver()            # Join + Anonimização (SHA-256) + Flag is_suspicious
├── create_gold_layer()           # Agregações por tipo_conta e tipo_movimento
├── load_data()                   # Salva Parquet (Silver/Gold) e CSV (Delivery)
└── run_pipeline()                # Orquestra o fluxo completo

IMPORTANTE - Configuração MongoDB JÁ EXISTE:
├── MONGO_URI configurada (linha 123-126)
├── spark.mongodb.read.connection.uri configurada (linha 142)
└── spark.mongodb.write.connection.uri configurada (linha 143)

MAS: A função extract_mongo_data() NÃO FOI IMPLEMENTADA!
     O pipeline só lê do PostgreSQL atualmente.
```
**Status:** ⚠️ 80% - Falta implementar extração do MongoDB

---

#### `etl/tests/test_pipeline.py` - Testes Unitários
```python
Testes implementados:
├── spark (fixture)                           # SparkSession para testes
└── test_transform_silver_anonymization_and_suspicious()
    ├── Testa Join correto
    ├── Testa Anonimização CPF (SHA-256, 64 chars)
    ├── Testa Anonimização Nome
    └── Testa Flag is_suspicious (Crédito negativo)
```
**Status:** ⚠️ 40% - Apenas 1 teste implementado

---

#### `rdbms_scripts/DDL.sql` - Estrutura do Banco
```sql
Tabelas definidas:
├── associados (id, nome, sobrenome, cpf, email, data_nascimento, created_at)
├── contas (id, id_associado FK, tipo_conta CHECK, agencia, numero_conta, created_at)
└── movimentacoes (id, id_conta FK, tipo_movimento, valor, data_movimento, descricao)
```
**Status:** ✅ Completo

---

#### `rdbms_scripts/DQL.sql` - Consultas Analíticas
```sql
Consultas implementadas:
├── Básicas (SELECT *)
├── Com Filtros (WHERE, JOIN)
├── Com Agregação (COUNT, SUM, AVG, GROUP BY)
├── Validação de Dados (Créditos negativos, Débitos positivos)
└── Analíticas (Ranking, Movimentações por mês, Faixa etária)
```
**Status:** ✅ Completo - Excelente para demonstrar visão analítica

---

#### `pyproject.toml` - Configuração do Projeto
```toml
Dependências principais:
├── Faker>=22.5.1
├── psycopg2-binary>=2.9.9
├── pymongo>=4.6.1
├── pandas>=2.2.0
├── pyspark>=3.5.0
├── delta-spark>=3.1.0        # JÁ ESTÁ INCLUÍDO!
└── python-dotenv>=1.2.1

Dev dependencies:
├── pytest>=8.0.0
└── ruff>=0.1.0
```
**Status:** ✅ Completo - Delta Lake já está nas dependências!

---

### 2.2 Arquivos VAZIOS (Placeholders)

| Arquivo | Propósito Esperado | Prioridade |
|---------|-------------------|------------|
| `config.py` | Centralizar configurações | BAIXA |
| `etl/jobs/ingestion.py` | Funções de extração | MÉDIA |
| `etl/jobs/transformation.py` | Funções de transformação | MÉDIA |
| `etl/utils/connections.py` | Gerenciar conexões | BAIXA |
| `etl/utils/logging.py` | Configuração de logs | BAIXA |
| `etl/utils/quality.py` | Métricas de qualidade | **ALTA** |
| `etl/tests/test_anonymization.py` | Testes de anonimização | MÉDIA |
| `etl/tests/test_transformation.py` | Testes de transformação | MÉDIA |
| `notebooks/dashboard.py` | Dashboard/Visualizações | **ALTA** |
| `run_pipeline.sh` | Script de execução | **ALTA** |

---

## 3. Gap Analysis - Requisitos vs Implementação

### 3.1 Matriz de Conformidade Atualizada

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        MATRIZ DE CONFORMIDADE v2.0                          │
├─────────────────────────────────────────────────────────────────────────────┤
│ REQUISITO                                    │ STATUS │ ARQUIVO/LOCAL       │
├──────────────────────────────────────────────┼────────┼─────────────────────┤
│ 1. MODELAGEM E CRIAÇÃO DE ESTRUTURA                                         │
├──────────────────────────────────────────────┼────────┼─────────────────────┤
│ Tabelas Associado, Conta, Movimentação       │   ✅   │ DDL.sql, generate_  │
│                                              │        │ data.py             │
│ Banco PostgreSQL                             │   ✅   │ docker-compose.yml  │
│ Massa de dados fictícia                      │   ✅   │ generate_data.py    │
│ MongoDB para dados semiestruturados          │   ✅   │ docker-compose.yml, │
│                                              │        │ generate_data.py    │
│ Scripts de criação e inserção                │   ✅   │ DDL.sql, DML.sql,   │
│                                              │        │ generate_data.py    │
├──────────────────────────────────────────────┼────────┼─────────────────────┤
│ 2. PIPELINE ETL                                                             │
├──────────────────────────────────────────────┼────────┼─────────────────────┤
│ Ler dados do SQL                             │   ✅   │ pipeline.py:158-176 │
│ Ler dados do MongoDB                         │   ❌   │ Configurado mas não │
│                                              │        │ implementado!       │
│ Transformações (agregações)                  │   ✅   │ pipeline.py:228-243 │
│ Transformações (anonimização)                │   ✅   │ pipeline.py:194-199 │
│ Transformações (validações)                  │   ✅   │ pipeline.py:201-207 │
│ CSV em diretório parametrizado               │   ✅   │ pipeline.py:246,    │
│                                              │        │ 271-277             │
│ Parquet ou Delta Lake                        │   ⚠️   │ Parquet sim,        │
│                                              │        │ Delta não usado     │
├──────────────────────────────────────────────┼────────┼─────────────────────┤
│ 3. QUALIDADE E SEGURANÇA                                                    │
├──────────────────────────────────────────────┼────────┼─────────────────────┤
│ Validações de integridade                    │   ✅   │ pipeline.py:201-207 │
│ Anonimização de dados sensíveis              │   ✅   │ pipeline.py:194-199 │
│ Logs de qualidade (% faltantes, duplicados)  │   ❌   │ quality.py VAZIO    │
├──────────────────────────────────────────────┼────────┼─────────────────────┤
│ 4. DOCUMENTAÇÃO E COLABORAÇÃO                                               │
├──────────────────────────────────────────────┼────────┼─────────────────────┤
│ README com decisões técnicas                 │   ✅   │ README.md           │
│ Visão analítica para área de negócio         │   ⚠️   │ DQL.sql tem queries │
│                                              │        │ mas falta notebook  │
├──────────────────────────────────────────────┼────────┼─────────────────────┤
│ 5. AUTOMAÇÃO E TESTES                                                       │
├──────────────────────────────────────────────┼────────┼─────────────────────┤
│ Testes unitários funções críticas            │   ⚠️   │ 1 teste em          │
│                                              │        │ test_pipeline.py    │
│ Docker (opcional)                            │   ✅   │ docker-compose.yml  │
│ Script de execução automatizada              │   ❌   │ run_pipeline.sh     │
│                                              │        │ VAZIO               │
│ Repositório privado GitHub                   │   ✅   │ .github/ existe     │
├──────────────────────────────────────────────┼────────┼─────────────────────┤
│ BÔNUS                                                                       │
├──────────────────────────────────────────────┼────────┼─────────────────────┤
│ Dashboard com estatísticas                   │   ❌   │ dashboard.py VAZIO  │
│ Versionamento de dados (Delta Lake)          │   ❌   │ delta-spark está    │
│                                              │        │ instalado mas não   │
│                                              │        │ usado               │
└──────────────────────────────────────────────┴────────┴─────────────────────┘
```

### 3.2 Gaps Críticos (Ordem de Prioridade)

| # | Gap | Impacto | Esforço | Arquivo a Modificar |
|---|-----|---------|---------|---------------------|
| 1 | **MongoDB não lido no pipeline** | CRÍTICO - Requisito explícito | 1-2h | `pipeline.py` |
| 2 | **Logs de qualidade inexistentes** | ALTO - Requisito explícito | 1h | `quality.py` |
| 3 | **Script de execução vazio** | ALTO - Requisito explícito | 30min | `run_pipeline.sh` ou `.ps1` |
| 4 | **Dashboard/Visão analítica** | ALTO - Requisito explícito | 2h | `dashboard.py` |
| 5 | **Testes insuficientes** | MÉDIO - Apenas 1 teste | 1-2h | `test_*.py` |
| 6 | **Delta Lake não usado** | BAIXO - Bônus | 30min | `pipeline.py` |

---

## 4. Plano de Execução Detalhado

### FASE 1: Corrigir Gaps CRÍTICOS

#### 1.1 Implementar Extração do MongoDB no Pipeline
**Prioridade:** CRÍTICA  
**Esforço:** 1-2 horas  
**Arquivo:** `etl/jobs/pipeline.py`

**O que já existe:**
- Configuração `MONGO_URI` (linha 123-126)
- Configuração Spark para MongoDB (linhas 142-143)
- Pacote `mongo-spark-connector` (linha 136)

**O que falta implementar:**
```python
# Adicionar após linha 176 (após extract_relational_data)

def extract_mongo_data(spark: SparkSession) -> DataFrame:
    """Extrai logs de interação do MongoDB (Camada Bronze)."""
    logger.info("Extraindo dados do MongoDB...")
    
    return (
        spark.read.format("mongodb")
        .option("uri", MONGO_URI)
        .load()
    )


def transform_mongo_silver(df_mongo: DataFrame) -> DataFrame:
    """Transforma logs do MongoDB para camada Silver."""
    logger.info("Transformando dados do MongoDB...")
    
    # Anonimização do CPF
    df_silver = df_mongo.withColumn(
        "cpf_hash", sha2(col("usuario_cpf"), 256)
    ).drop("usuario_cpf")
    
    # Flatten do campo detalhes (nested)
    df_silver = df_silver.select(
        col("cpf_hash"),
        col("acao"),
        col("plataforma"),
        col("timestamp"),
        col("detalhes.ip").alias("ip"),
        col("detalhes.session_id").alias("session_id"),
        current_timestamp().alias("processed_at")
    )
    
    return df_silver


def create_mongo_gold(df_silver: DataFrame) -> DataFrame:
    """Agregações de interações para camada Gold."""
    logger.info("Criando agregações de interações...")
    
    return (
        df_silver
        .groupBy("acao", "plataforma")
        .agg(
            count("*").alias("total_acoes"),
            countDistinct("cpf_hash").alias("usuarios_unicos")
        )
        .orderBy("total_acoes", ascending=False)
    )
```

**Modificar `run_pipeline()`:**
```python
def run_pipeline():
    spark = get_spark_session()
    
    try:
        # === DADOS RELACIONAIS (PostgreSQL) ===
        relational_dfs = extract_relational_data(spark)
        df_silver = transform_silver(relational_dfs)
        
        suspicious_count = df_silver.filter(col("is_suspicious") == True).count()
        logger.info(f"Transações suspeitas encontradas: {suspicious_count}")
        
        df_gold = create_gold_layer(df_silver)
        
        # === DADOS SEMIESTRUTURADOS (MongoDB) ===
        df_mongo_raw = extract_mongo_data(spark)
        df_mongo_silver = transform_mongo_silver(df_mongo_raw)
        df_mongo_gold = create_mongo_gold(df_mongo_silver)
        
        logger.info("Prévia - Agregações de Interações:")
        df_mongo_gold.show()
        
        # === PERSISTÊNCIA ===
        load_data(df_silver, df_gold)
        load_mongo_data(df_mongo_silver, df_mongo_gold)
        
    except Exception as e:
        logger.error(f"Falha no pipeline: {e}")
        raise
    finally:
        spark.stop()
        logger.info("Pipeline finalizado.")
```

---

#### 1.2 Implementar Logs de Qualidade
**Prioridade:** ALTA  
**Esforço:** 1 hora  
**Arquivo:** `etl/utils/quality.py`

```python
"""
Módulo de Data Quality para o pipeline ETL.
Gera métricas de qualidade: % nulos, % duplicados, etc.
"""

import json
import logging
from datetime import datetime
from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, count, when

logger = logging.getLogger(__name__)


def calculate_null_percentage(df: DataFrame) -> dict[str, float]:
    """Calcula percentual de nulos por coluna."""
    total_rows = df.count()
    if total_rows == 0:
        return {}
    
    null_counts = {}
    for column in df.columns:
        null_count = df.filter(col(column).isNull()).count()
        null_counts[column] = round((null_count / total_rows) * 100, 2)
    
    return null_counts


def calculate_duplicate_percentage(
    df: DataFrame, 
    key_columns: list[str] | None = None
) -> float:
    """Calcula percentual de duplicados."""
    total_rows = df.count()
    if total_rows == 0:
        return 0.0
    
    if key_columns:
        distinct_count = df.select(key_columns).distinct().count()
    else:
        distinct_count = df.distinct().count()
    
    duplicate_count = total_rows - distinct_count
    return round((duplicate_count / total_rows) * 100, 2)


def generate_quality_report(
    df: DataFrame, 
    dataset_name: str,
    key_columns: list[str] | None = None
) -> dict[str, Any]:
    """Gera relatório completo de qualidade."""
    logger.info(f"Gerando relatório de qualidade para: {dataset_name}")
    
    total_rows = df.count()
    null_percentages = calculate_null_percentage(df)
    duplicate_percentage = calculate_duplicate_percentage(df, key_columns)
    
    # Calcular score de qualidade (0-100)
    avg_null = sum(null_percentages.values()) / len(null_percentages) if null_percentages else 0
    quality_score = max(0, 100 - avg_null - duplicate_percentage)
    
    report = {
        "dataset": dataset_name,
        "timestamp": datetime.now().isoformat(),
        "metrics": {
            "total_rows": total_rows,
            "duplicate_percentage": duplicate_percentage,
            "null_percentages": null_percentages,
            "quality_score": round(quality_score, 2)
        }
    }
    
    logger.info(f"Quality Score [{dataset_name}]: {quality_score:.2f}%")
    logger.info(f"Duplicados: {duplicate_percentage:.2f}%")
    logger.info(f"Média de Nulos: {avg_null:.2f}%")
    
    return report


def save_quality_report(report: dict, output_path: str) -> None:
    """Salva relatório de qualidade em JSON."""
    import os
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2, ensure_ascii=False)
    
    logger.info(f"Relatório salvo em: {output_path}")
```

---

#### 1.3 Criar Script de Execução Automatizada
**Prioridade:** ALTA  
**Esforço:** 30 minutos  
**Arquivo:** `scripts/run_pipeline.ps1` (novo)

```powershell
# =============================================================================
# run_pipeline.ps1 - Script de Execução Automatizada do Pipeline ETL
# =============================================================================

param(
    [switch]$SkipDataGen,
    [switch]$SkipTests,
    [switch]$CleanData,
    [string]$OutputPath = "data_lake"
)

$ErrorActionPreference = "Stop"
$venvPython = ".\.venv\Scripts\python.exe"

Write-Host ""
Write-Host "╔═══════════════════════════════════════════════════════════════╗" -ForegroundColor Cyan
Write-Host "║        SiCooperative - Pipeline ETL de Dados                  ║" -ForegroundColor Cyan
Write-Host "╚═══════════════════════════════════════════════════════════════╝" -ForegroundColor Cyan
Write-Host ""

# -----------------------------------------------------------------------------
# 1. Verificar Pré-requisitos
# -----------------------------------------------------------------------------
Write-Host "[1/6] Verificando pré-requisitos..." -ForegroundColor Yellow

# Python/venv
if (-not (Test-Path $venvPython)) {
    Write-Host "ERRO: Ambiente virtual não encontrado!" -ForegroundColor Red
    Write-Host "Execute: uv sync" -ForegroundColor Yellow
    exit 1
}
Write-Host "  ✓ Python venv encontrado" -ForegroundColor Green

# Docker
$dockerStatus = docker info 2>&1
if ($LASTEXITCODE -ne 0) {
    Write-Host "ERRO: Docker não está rodando!" -ForegroundColor Red
    exit 1
}
Write-Host "  ✓ Docker está rodando" -ForegroundColor Green

# -----------------------------------------------------------------------------
# 2. Iniciar Infraestrutura (se necessário)
# -----------------------------------------------------------------------------
Write-Host ""
Write-Host "[2/6] Verificando infraestrutura Docker..." -ForegroundColor Yellow

$pgStatus = docker ps --filter "name=sicoop_postgres" --format "{{.Status}}" 2>&1
$mongoStatus = docker ps --filter "name=sicoop_mongo" --format "{{.Status}}" 2>&1

if (-not $pgStatus -or -not $mongoStatus) {
    Write-Host "  Iniciando containers..." -ForegroundColor Yellow
    docker-compose up -d
    Write-Host "  Aguardando containers ficarem saudáveis (30s)..." -ForegroundColor Yellow
    Start-Sleep -Seconds 30
}

Write-Host "  ✓ PostgreSQL: $pgStatus" -ForegroundColor Green
Write-Host "  ✓ MongoDB: $mongoStatus" -ForegroundColor Green

# -----------------------------------------------------------------------------
# 3. Limpar dados anteriores (opcional)
# -----------------------------------------------------------------------------
if ($CleanData -and (Test-Path $OutputPath)) {
    Write-Host ""
    Write-Host "[3/6] Limpando dados anteriores..." -ForegroundColor Yellow
    Remove-Item -Recurse -Force $OutputPath
    Write-Host "  ✓ Diretório $OutputPath removido" -ForegroundColor Green
} else {
    Write-Host ""
    Write-Host "[3/6] Mantendo dados anteriores (use -CleanData para limpar)" -ForegroundColor Gray
}

# -----------------------------------------------------------------------------
# 4. Gerar Dados Sintéticos
# -----------------------------------------------------------------------------
if (-not $SkipDataGen) {
    Write-Host ""
    Write-Host "[4/6] Gerando dados sintéticos..." -ForegroundColor Yellow
    & $venvPython data_generator/generate_data.py
    if ($LASTEXITCODE -ne 0) {
        Write-Host "ERRO: Falha na geração de dados!" -ForegroundColor Red
        exit 1
    }
    Write-Host "  ✓ Dados gerados com sucesso" -ForegroundColor Green
} else {
    Write-Host ""
    Write-Host "[4/6] Pulando geração de dados (--SkipDataGen)" -ForegroundColor Gray
}

# -----------------------------------------------------------------------------
# 5. Executar Pipeline ETL
# -----------------------------------------------------------------------------
Write-Host ""
Write-Host "[5/6] Executando Pipeline ETL..." -ForegroundColor Yellow
& $venvPython etl/jobs/pipeline.py
if ($LASTEXITCODE -ne 0) {
    Write-Host "ERRO: Falha no pipeline ETL!" -ForegroundColor Red
    exit 1
}
Write-Host "  ✓ Pipeline executado com sucesso" -ForegroundColor Green

# -----------------------------------------------------------------------------
# 6. Executar Testes
# -----------------------------------------------------------------------------
if (-not $SkipTests) {
    Write-Host ""
    Write-Host "[6/6] Executando testes..." -ForegroundColor Yellow
    & $venvPython -m pytest etl/tests -v --tb=short
    if ($LASTEXITCODE -ne 0) {
        Write-Host "AVISO: Alguns testes falharam!" -ForegroundColor Yellow
    } else {
        Write-Host "  ✓ Todos os testes passaram" -ForegroundColor Green
    }
} else {
    Write-Host ""
    Write-Host "[6/6] Pulando testes (--SkipTests)" -ForegroundColor Gray
}

# -----------------------------------------------------------------------------
# Resumo Final
# -----------------------------------------------------------------------------
Write-Host ""
Write-Host "╔═══════════════════════════════════════════════════════════════╗" -ForegroundColor Green
Write-Host "║                    PIPELINE CONCLUÍDO!                        ║" -ForegroundColor Green
Write-Host "╚═══════════════════════════════════════════════════════════════╝" -ForegroundColor Green
Write-Host ""
Write-Host "Dados disponíveis em:" -ForegroundColor Cyan
Write-Host "  • Silver (Parquet): $OutputPath/silver/movimentacoes/" -ForegroundColor White
Write-Host "  • Gold (Parquet):   $OutputPath/gold/analitico_transacoes/" -ForegroundColor White
Write-Host "  • Delivery (CSV):   $OutputPath/delivery/relatorio_final/" -ForegroundColor White
Write-Host ""
```

---

#### 1.4 Implementar Dashboard/Visão Analítica
**Prioridade:** ALTA  
**Esforço:** 2 horas  
**Arquivo:** `notebooks/dashboard.py`

```python
"""
Dashboard Analítico - SiCooperative LTDA
Visão para área de negócio com estatísticas dos dados.

Executar com: python notebooks/dashboard.py
Ou em Jupyter: jupyter notebook notebooks/
"""

import pandas as pd
import matplotlib.pyplot as plt
from pathlib import Path

# Configuração de estilo
plt.style.use('seaborn-v0_8-whitegrid')
plt.rcParams['figure.figsize'] = (12, 6)
plt.rcParams['font.size'] = 10


def load_gold_data() -> pd.DataFrame:
    """Carrega dados da camada Gold."""
    gold_path = Path("data_lake/gold/analitico_transacoes")
    
    if not gold_path.exists():
        raise FileNotFoundError(
            "Dados Gold não encontrados. Execute o pipeline primeiro."
        )
    
    return pd.read_parquet(gold_path)


def load_delivery_data() -> pd.DataFrame:
    """Carrega dados da camada Delivery (CSV)."""
    delivery_path = Path("data_lake/delivery/relatorio_final")
    
    csv_files = list(delivery_path.glob("*.csv"))
    if not csv_files:
        raise FileNotFoundError("CSV não encontrado na camada Delivery.")
    
    return pd.read_csv(csv_files[0])


def plot_movimentacoes_por_tipo_conta(df: pd.DataFrame) -> None:
    """Gráfico de barras: Volume por tipo de conta."""
    fig, ax = plt.subplots()
    
    data = df.groupby("tipo_conta")["valor_total"].sum().sort_values(ascending=False)
    
    colors = ['#2ecc71', '#3498db', '#9b59b6']
    bars = ax.bar(data.index, data.values, color=colors)
    
    ax.set_title("Volume Total por Tipo de Conta", fontsize=14, fontweight='bold')
    ax.set_xlabel("Tipo de Conta")
    ax.set_ylabel("Valor Total (R$)")
    
    # Adicionar valores nas barras
    for bar, value in zip(bars, data.values):
        ax.text(bar.get_x() + bar.get_width()/2, bar.get_height() + 1000,
                f'R$ {value:,.2f}', ha='center', va='bottom', fontsize=9)
    
    plt.tight_layout()
    plt.savefig("data_lake/delivery/grafico_tipo_conta.png", dpi=150)
    plt.show()


def plot_movimentacoes_por_tipo_movimento(df: pd.DataFrame) -> None:
    """Gráfico de pizza: Distribuição por tipo de movimento."""
    fig, ax = plt.subplots()
    
    data = df.groupby("tipo_movimento")["qtd_transacoes"].sum()
    
    colors = ['#e74c3c', '#2ecc71', '#3498db', '#f39c12', '#9b59b6']
    explode = [0.05] * len(data)
    
    ax.pie(data.values, labels=data.index, autopct='%1.1f%%',
           colors=colors, explode=explode, shadow=True)
    
    ax.set_title("Distribuição por Tipo de Movimento", fontsize=14, fontweight='bold')
    
    plt.tight_layout()
    plt.savefig("data_lake/delivery/grafico_tipo_movimento.png", dpi=150)
    plt.show()


def plot_valor_medio_por_tipo(df: pd.DataFrame) -> None:
    """Gráfico de barras horizontais: Valor médio por tipo."""
    fig, ax = plt.subplots()
    
    data = df.groupby("tipo_movimento")["valor_medio"].mean().sort_values()
    
    colors = ['#e74c3c' if v < 0 else '#2ecc71' for v in data.values]
    ax.barh(data.index, data.values, color=colors)
    
    ax.set_title("Valor Médio por Tipo de Movimento", fontsize=14, fontweight='bold')
    ax.set_xlabel("Valor Médio (R$)")
    ax.axvline(x=0, color='black', linewidth=0.5)
    
    plt.tight_layout()
    plt.savefig("data_lake/delivery/grafico_valor_medio.png", dpi=150)
    plt.show()


def generate_summary_report(df: pd.DataFrame) -> None:
    """Gera relatório resumido para área de negócio."""
    print("\n" + "="*60)
    print("       RELATÓRIO ANALÍTICO - SiCooperative LTDA")
    print("="*60)
    
    total_transacoes = df["qtd_transacoes"].sum()
    valor_total = df["valor_total"].sum()
    
    print(f"\n📊 RESUMO EXECUTIVO")
    print(f"   • Total de Transações: {total_transacoes:,}")
    print(f"   • Volume Total: R$ {valor_total:,.2f}")
    
    print(f"\n📈 POR TIPO DE CONTA")
    for tipo in df["tipo_conta"].unique():
        subset = df[df["tipo_conta"] == tipo]
        print(f"   • {tipo}: {subset['qtd_transacoes'].sum():,} transações")
    
    print(f"\n💰 POR TIPO DE MOVIMENTO")
    for tipo in df["tipo_movimento"].unique():
        subset = df[df["tipo_movimento"] == tipo]
        print(f"   • {tipo}: R$ {subset['valor_total'].sum():,.2f}")
    
    print("\n" + "="*60)


def main():
    """Função principal do dashboard."""
    print("Carregando dados...")
    
    try:
        df = load_gold_data()
    except FileNotFoundError as e:
        print(f"ERRO: {e}")
        return
    
    print(f"Dados carregados: {len(df)} registros")
    
    # Gerar relatório textual
    generate_summary_report(df)
    
    # Gerar gráficos
    print("\nGerando visualizações...")
    plot_movimentacoes_por_tipo_conta(df)
    plot_movimentacoes_por_tipo_movimento(df)
    plot_valor_medio_por_tipo(df)
    
    print("\n✅ Dashboard gerado com sucesso!")
    print("   Gráficos salvos em: data_lake/delivery/")


if __name__ == "__main__":
    main()
```

---

### FASE 2: Expandir Testes

#### 2.1 Adicionar Testes de Qualidade
**Arquivo:** `etl/tests/test_transformation.py`

```python
"""Testes para funções de transformação."""

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

from etl.jobs.pipeline import create_gold_layer


@pytest.fixture(scope="session")
def spark():
    """SparkSession para testes."""
    return (
        SparkSession.builder
        .master("local[1]")
        .appName("TestTransformation")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )


def test_create_gold_layer_excludes_suspicious(spark):
    """Testa se a camada Gold exclui transações suspeitas."""
    # Dados de teste
    schema = StructType([
        StructField("movimentacao_id", IntegerType()),
        StructField("tipo_conta", StringType()),
        StructField("tipo_movimento", StringType()),
        StructField("valor", IntegerType()),
        StructField("is_suspicious", StringType()),
    ])
    
    data = [
        (1, "Corrente", "Credito", 100, False),
        (2, "Corrente", "Credito", 200, False),
        (3, "Corrente", "Credito", -50, True),  # Suspeito - deve ser excluído
    ]
    
    df_silver = spark.createDataFrame(data, schema)
    df_gold = create_gold_layer(df_silver)
    
    # Verificar que só tem 1 grupo (os 2 não-suspeitos)
    result = df_gold.collect()
    assert len(result) == 1
    assert result[0]["qtd_transacoes"] == 2
    assert result[0]["valor_total"] == 300


def test_create_gold_layer_aggregations(spark):
    """Testa se as agregações estão corretas."""
    schema = StructType([
        StructField("movimentacao_id", IntegerType()),
        StructField("tipo_conta", StringType()),
        StructField("tipo_movimento", StringType()),
        StructField("valor", IntegerType()),
        StructField("is_suspicious", StringType()),
    ])
    
    data = [
        (1, "Corrente", "Credito", 100, False),
        (2, "Corrente", "Credito", 200, False),
        (3, "Poupanca", "Debito", -50, False),
    ]
    
    df_silver = spark.createDataFrame(data, schema)
    df_gold = create_gold_layer(df_silver)
    
    results = {(r["tipo_conta"], r["tipo_movimento"]): r for r in df_gold.collect()}
    
    assert ("Corrente", "Credito") in results
    assert results[("Corrente", "Credito")]["valor_total"] == 300
    assert results[("Corrente", "Credito")]["valor_medio"] == 150.0
```

---

### FASE 3: Implementar Bônus (Delta Lake)

#### 3.1 Modificar Pipeline para usar Delta
**Arquivo:** `etl/jobs/pipeline.py`

Modificar `get_spark_session()`:
```python
def get_spark_session(app_name: str = "SicoopETL") -> SparkSession:
    """Inicializa SparkSession com suporte a Delta Lake."""
    packages = [
        "org.postgresql:postgresql:42.6.0",
        "org.mongodb.spark:mongo-spark-connector_2.12:10.2.1",
        "io.delta:delta-spark_2.12:3.1.0"  # Adicionar Delta
    ]
    
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.jars.packages", ",".join(packages))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", 
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # ... resto das configs
        .getOrCreate()
    )
```

Modificar `load_data()`:
```python
def load_data(df_silver: DataFrame, df_gold: DataFrame, output_path: str = "data_lake"):
    """Escreve dados em Delta Lake."""
    
    # Silver em Delta (com versionamento!)
    (
        df_silver.write
        .format("delta")
        .mode("overwrite")
        .partitionBy("tipo_conta")
        .save(f"{output_path}/silver/movimentacoes")
    )
    logger.info("Camada Silver salva (Delta Lake).")
    
    # Gold em Delta
    (
        df_gold.write
        .format("delta")
        .mode("overwrite")
        .save(f"{output_path}/gold/analitico_transacoes")
    )
    
    # CSV para área de negócio (mantém)
    (
        df_gold.coalesce(1)
        .write.mode("overwrite")
        .option("header", "true")
        .csv(f"{output_path}/delivery/relatorio_final")
    )
    logger.info("Camada Gold salva (Delta + CSV).")
```

---

## 5. Cronograma de Tarefas

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    SEQUÊNCIA DE IMPLEMENTAÇÃO v2.0                          │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  BLOCO 1 - CRÍTICO (Requisitos obrigatórios faltantes)          ~3-4h      │
│  ├── 1.1 Implementar extração MongoDB no pipeline ────────────── [1-2h]    │
│  ├── 1.2 Implementar logs de qualidade (quality.py) ──────────── [1h]      │
│  └── 1.3 Criar script de execução (run_pipeline.ps1) ─────────── [30min]   │
│                                                                             │
│  BLOCO 2 - APRESENTAÇÃO (Visão para negócio)                    ~2h        │
│  └── 1.4 Implementar dashboard (dashboard.py) ────────────────── [2h]      │
│                                                                             │
│  BLOCO 3 - QUALIDADE (Testes)                                   ~1-2h      │
│  ├── 2.1 Testes de transformação ─────────────────────────────── [1h]      │
│  └── 2.2 Testes de qualidade ─────────────────────────────────── [30min]   │
│                                                                             │
│  BLOCO 4 - BÔNUS (Diferencial)                                  ~1h        │
│  └── 3.1 Implementar Delta Lake ──────────────────────────────── [1h]      │
│                                                                             │
│  BLOCO 5 - FINALIZAÇÃO                                          ~1h        │
│  ├── Atualizar README com novas funcionalidades                            │
│  ├── Revisar código (lint/format)                                          │
│  └── Testar execução completa do zero                                      │
│                                                                             │
│  ═══════════════════════════════════════════════════════════════════════   │
│  TEMPO TOTAL ESTIMADO: 8-10 horas                                          │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## 6. Checklist de Entrega

### Requisitos Obrigatórios

```
MODELAGEM E CRIAÇÃO DE ESTRUTURA
[✅] Tabelas Associado, Conta, Movimentação criadas
[✅] PostgreSQL configurado e funcional
[✅] Massa de dados fictícia inserida
[✅] MongoDB com dados semiestruturados
[✅] Scripts de criação e inserção documentados

PIPELINE ETL
[✅] Leitura de dados do PostgreSQL
[❌] Leitura de dados do MongoDB              ← IMPLEMENTAR
[✅] Transformações de agregação
[✅] Anonimização de CPF e Nome
[✅] Validações de integridade
[✅] Saída CSV em diretório parametrizado
[✅] Saída em Parquet

QUALIDADE E SEGURANÇA
[✅] Validação de valores negativos
[✅] Anonimização LGPD implementada
[❌] Log de % dados faltantes                 ← IMPLEMENTAR
[❌] Log de % dados duplicados                ← IMPLEMENTAR

DOCUMENTAÇÃO
[✅] README com decisões técnicas
[✅] README com instruções de execução
[✅] README com pontos de melhoria
[✅] README com dificuldades encontradas
[❌] Visão analítica para área de negócio     ← IMPLEMENTAR

AUTOMAÇÃO E TESTES
[⚠️] Testes unitários (1 de 3+)              ← EXPANDIR
[✅] Docker configurado
[❌] Script de execução automatizada          ← IMPLEMENTAR
[✅] Repositório no GitHub
```

### Itens Bônus

```
[❌] Dashboard com estatísticas               ← IMPLEMENTAR
[❌] Versionamento de dados (Delta Lake)      ← IMPLEMENTAR
```

---

## Próximos Passos Imediatos

1. **AGORA**: Implementar extração do MongoDB (`pipeline.py`)
2. **DEPOIS**: Implementar logs de qualidade (`quality.py`)
3. **EM SEGUIDA**: Criar script de execução (`run_pipeline.ps1`)
4. **ENTÃO**: Implementar dashboard (`dashboard.py`)
5. **POR FIM**: Expandir testes e implementar Delta Lake

---

*Documento revisado em 15/01/2026 - Versão 2.0*
