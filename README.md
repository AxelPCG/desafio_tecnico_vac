# Desafio Técnico - Engenheiro de Dados Sênior

## SiCooperative LTDA - Pipeline de Dados

Pipeline de ETL (Extract, Transform, Load) para consolidação de dados de associados, contas e movimentações financeiras em um Data Lake, utilizando arquitetura em camadas (Bronze/Silver/Gold).

---

## Sumário

- [Contexto do Desafio](#contexto-do-desafio)
- [Arquitetura da Solução](#arquitetura-da-solução)
- [Tecnologias Utilizadas](#tecnologias-utilizadas)
- [Estrutura do Projeto](#estrutura-do-projeto)
- [Modelagem de Dados](#modelagem-de-dados)
- [Scripts e Componentes](#scripts-e-componentes)
- [Instruções de Execução](#instruções-de-execução)
- [Testes](#testes)
- [Decisões Técnicas](#decisões-técnicas)
- [Pontos de Melhoria](#pontos-de-melhoria)
- [Dificuldades Encontradas](#dificuldades-encontradas)

---

## Contexto do Desafio

A SiCooperative LTDA está em processo de modernização da sua arquitetura de dados. O objetivo é consolidar dados de múltiplas fontes (relacionais e não relacionais) em um Data Lake, garantindo:

- **Qualidade**: Validações de integridade e logs de qualidade
- **Segurança**: Anonimização de dados sensíveis (LGPD)
- **Escalabilidade**: Uso de processamento distribuído com PySpark

---

## Arquitetura da Solução

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                              FONTES DE DADOS                                │
├─────────────────────────────────┬───────────────────────────────────────────┤
│         PostgreSQL              │              MongoDB                      │
│  ┌───────────┐ ┌───────────┐    │   ┌─────────────────────────────────┐     │
│  │ associados│ │  contas   │    │   │  interacoes (logs de usuário)   │     │
│  └───────────┘ └───────────┘    │   └─────────────────────────────────┘     │
│  ┌───────────────────────────┐  │                                           │
│  │     movimentacoes         │  │                                           │
│  └───────────────────────────┘  │                                           │
└─────────────────────────────────┴───────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                          PIPELINE ETL (PySpark)                             │
│  ┌─────────────────────────────────────────────────────────────────────┐    │
│  │ EXTRACT: Leitura via JDBC (Postgres) e Spark MongoDB Connector      │    │
│  └─────────────────────────────────────────────────────────────────────┘    │
│                                    │                                        │
│                                    ▼                                        │
│  ┌─────────────────────────────────────────────────────────────────────┐    │
│  │ TRANSFORM:                                                          │    │
│  │   - Join das tabelas relacionais                                    │    │
│  │   - Anonimização (SHA-256): CPF, Nome                               │    │
│  │   - Validação de integridade (transações suspeitas)                 │    │
│  │   - Agregações analíticas                                           │    │
│  └─────────────────────────────────────────────────────────────────────┘    │
│                                    │                                        │
│                                    ▼                                        │
│  ┌─────────────────────────────────────────────────────────────────────┐    │
│  │ LOAD: Escrita em Parquet (particionado) e CSV                       │    │
│  └─────────────────────────────────────────────────────────────────────┘    │
└─────────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                              DATA LAKE                                      │
├─────────────────────────────────────────────────────────────────────────────┤
│  ┌─────────────┐    ┌─────────────┐    ┌─────────────────────────────────┐  │
│  │   SILVER    │    │    GOLD     │    │          DELIVERY               │  │
│  │  (Parquet)  │    │  (Parquet)  │    │           (CSV)                 │  │
│  │             │    │             │    │                                 │  │
│  │ movimentac- │    │ analitico_  │    │     relatorio_final             │  │
│  │ oes/        │    │ transacoes  │    │     (para área de negócio)      │  │
│  │ partitioned │    │             │    │                                 │  │
│  │ by tipo_    │    │             │    │                                 │  │
│  │ conta       │    │             │    │                                 │  │
│  └─────────────┘    └─────────────┘    └─────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────────────────┘
```

### Camadas do Data Lake

| Camada | Descrição | Formato | Particionamento |
|--------|-----------|---------|-----------------|
| **Silver** | Dados limpos, anonimizados e validados | Delta Lake | `tipo_conta` |
| **Gold** | Agregações analíticas para consumo | Delta Lake | - |
| **Delivery** | Relatórios para área de negócio | CSV | - |
| **Quality** | Relatórios de qualidade de dados | CSV | - |

---

## Tecnologias Utilizadas

| Categoria | Tecnologia | Versão | Justificativa |
|-----------|------------|--------|---------------|
| **Linguagem** | Python | 3.12+ | Ecossistema rico para dados |
| **Processamento** | PySpark | 3.5.x | Processamento distribuído |
| **Data Lake** | Delta Lake | 3.1.0 | Versionamento e ACID |
| **Banco Relacional** | PostgreSQL | 13 | Robusto, ACID compliant |
| **Banco NoSQL** | MongoDB | 5.0 | Dados semiestruturados |
| **Containerização** | Docker | - | Ambiente reproduzível |
| **Gerenciador de Pacotes** | uv | latest | Rápido e moderno |
| **Linter/Formatter** | Ruff | 0.1.0+ | Rápido, substitui flake8+black+isort |
| **Testes** | pytest | 8.0.0+ | Framework padrão Python |
| **CI/CD** | GitHub Actions | - | Automação de lint |

---

## Estrutura do Projeto

```
desafio_tecnico_vac/
│
├── .github/
│   └── workflows/
│       └── lint.yml              # CI: Lint e formatação automática
│
├── data_generator/
│   └── generate_data.py          # Gerador de dados sintéticos
│
├── data_lake/                    # Saída do pipeline ETL
│   ├── silver/
│   │   ├── movimentacoes/        # Delta Lake particionado por tipo_conta
│   │   └── interacoes/           # Parquet (dados MongoDB)
│   ├── gold/
│   │   ├── analitico_transacoes/ # Delta Lake - agregações financeiras
│   │   └── analitico_interacoes/ # Parquet - agregações de interações
│   ├── delivery/
│   │   ├── relatorio_transacoes/ # CSV para área de negócio
│   │   ├── relatorio_interacoes/ # CSV de interações
│   │   └── relatorios_negocio/   # CSVs do dashboard analítico
│   └── quality/
│       └── quality_report.csv    # Relatório de qualidade de dados
│
├── etl/
│   ├── jobs/
│   │   └── pipeline.py           # Pipeline ETL principal
│   ├── tests/
│   │   └── test_pipeline.py      # Testes unitários (5 testes)
│   └── utils/
│       └── quality.py            # Módulo de qualidade de dados
│
├── notebooks/
│   └── dashboard.py              # Dashboard analítico para negócio
│
├── hadoop_v3/                    # Dependências Windows (winutils.exe)
│   └── bin/
│       ├── hadoop.dll
│       └── winutils.exe
│
├── rdbms_scripts/                # Scripts SQL documentados
│   ├── DDL.sql                   # Estrutura das tabelas
│   ├── DML.sql                   # Exemplos de manipulação
│   └── DQL.sql                   # Consultas analíticas
│
├── scripts/                      # Scripts auxiliares PowerShell
│   ├── check.ps1                 # Executa lint + format
│   ├── format.ps1                # Formatação de código
│   ├── lint.ps1                  # Verificação de estilo
│   └── test.ps1                  # Execução de testes
│
├── docs/                         # Documentação do desafio
│
├── .env                          # Variáveis de ambiente (não versionado)
├── docker-compose.yml            # Infraestrutura containerizada
├── pyproject.toml                # Configuração do projeto e dependências
├── uv.lock                       # Lock file de dependências
└── README.md                     # Este arquivo
```

---

## Modelagem de Dados

### Diagrama Entidade-Relacionamento (PostgreSQL)

```
┌─────────────────────┐       ┌─────────────────────┐       ┌─────────────────────┐
│     associados      │       │       contas        │       │   movimentacoes     │
├─────────────────────┤       ├─────────────────────┤       ├─────────────────────┤
│ id (PK)             │──┐    │ id (PK)             │──┐    │ id (PK)             │
│ nome                │  │    │ id_associado (FK)   │◄─┘    │ id_conta (FK)       │◄─┘
│ sobrenome           │  └───►│ tipo_conta          │       │ tipo_movimento      │
│ cpf (UNIQUE)        │       │ agencia             │       │ valor               │
│ email               │       │ numero_conta (UNQ)  │       │ data_movimento      │
│ data_nascimento     │       │ created_at          │       │ descricao           │
│ created_at          │       └─────────────────────┘       └─────────────────────┘
└─────────────────────┘
```

### Tipos de Conta
- `Corrente`
- `Poupanca`
- `Investimento`

### Tipos de Movimento
- `Credito` (entrada)
- `Debito` (saída)
- `PIX_Enviado` (saída)
- `PIX_Recebido` (entrada)
- `Boleto` (saída)

### Estrutura MongoDB (Logs de Interação)

```json
{
  "usuario_cpf": "123.456.789-00",
  "acao": "login | view_statement | transfer_error | update_profile | logout",
  "plataforma": "iOS | Android | Web",
  "timestamp": "2025-01-15T10:30:00Z",
  "detalhes": {
    "ip": "192.168.1.1",
    "session_id": "uuid-v4",
    "lat": "-23.5505",
    "long": "-46.6333"
  }
}
```

---

## Scripts e Componentes

### 1. Gerador de Dados (`data_generator/generate_data.py`)

Script responsável por criar dados sintéticos para testes.

**Funcionalidades:**
- Conexão com PostgreSQL e MongoDB via variáveis de ambiente
- Geração de dados brasileiros realistas (Faker pt_BR)
- Criação de estrutura DDL automaticamente
- **Inserção intencional de dados sujos** (5% de transações com valores inconsistentes)

**Funções principais:**

| Função | Descrição |
|--------|-----------|
| `get_postgres_connection()` | Estabelece conexão com PostgreSQL |
| `get_mongo_collection()` | Retorna collection `interacoes` do MongoDB |
| `create_tables(conn)` | Executa DDL para criar estrutura |
| `generate_postgres_data(conn, num_associados, max_movimentacoes)` | Gera associados, contas e movimentações |
| `generate_mongo_data(collection, num_records)` | Gera logs de interação |

**Dados gerados por padrão:**
- 50 associados
- 1-2 contas por associado
- 5-20 movimentações por conta
- 200 logs de interação no MongoDB

**Execução:**
```bash
python data_generator/generate_data.py
```

---

### 2. Pipeline ETL (`etl/jobs/pipeline.py`)

Pipeline principal de processamento de dados usando PySpark.

**Arquitetura do Pipeline:**

```
┌──────────────────┐    ┌──────────────────┐    ┌──────────────────┐
│     EXTRACT      │───►│    TRANSFORM     │───►│      LOAD        │
│   (Bronze)       │    │    (Silver)      │    │   (Gold/CSV)     │
└──────────────────┘    └──────────────────┘    └──────────────────┘
```

**Funções principais:**

| Função | Camada | Descrição |
|--------|--------|-----------|
| `setup_windows_environment()` | Infra | Configura HADOOP_HOME e dependências Windows |
| `get_spark_session()` | Infra | Inicializa SparkSession com drivers JDBC e MongoDB |
| `extract_relational_data(spark)` | Bronze | Lê tabelas do PostgreSQL |
| `transform_silver(dfs)` | Silver | Aplica joins, anonimização e validações |
| `create_gold_layer(df_silver)` | Gold | Cria agregações analíticas |
| `load_data(df_silver, df_gold, output_path)` | Load | Persiste em Parquet e CSV |
| `run_pipeline()` | Orquestração | Executa o pipeline completo |

**Transformações aplicadas (Silver):**

1. **Join das tabelas**: `movimentacoes` ↔ `contas` ↔ `associados`
2. **Anonimização LGPD**:
   - `cpf_hash`: SHA-256 do CPF
   - `nome_hash`: SHA-256 do nome completo
3. **Validação de integridade**:
   - Flag `is_suspicious` para transações de Crédito com valor negativo

**Agregações (Gold):**

```
GROUP BY tipo_conta, tipo_movimento
AGGREGATE:
  - valor_total (SUM)
  - valor_medio (AVG)
  - qtd_transacoes (COUNT)
```

**Execução:**
```bash
python etl/jobs/pipeline.py
```

---

### 3. Testes Unitários (`etl/tests/test_pipeline.py`)

Testes automatizados para validar funções críticas do pipeline.

**Cobertura de testes (5 testes):**

| Teste | Validação |
|-------|-----------|
| `test_transform_silver_schema` | Schema correto da camada Silver |
| `test_create_gold_layer_schema` | Schema correto da camada Gold |
| `test_create_mongo_gold_pandas` | Agregações de interações MongoDB |
| `test_anonymization_sha256` | Hash SHA-256 de 64 caracteres |
| `test_suspicious_transaction_logic` | Detecção de créditos negativos |

**Execução:**
```powershell
# Via script PowerShell
.\scripts\test.ps1

# Via pytest direto
.\.venv\Scripts\python.exe -m pytest etl/tests -v

# Via uv (se disponível no PATH)
uv run pytest etl/tests -v
```

---

### 4. Dashboard Analítico (`notebooks/dashboard.py`)

Dashboard para área de negócio com visão analítica dos dados processados.

**Funcionalidades:**
- Resumo executivo (total transações, volume financeiro)
- Análise por tipo de conta
- Análise por tipo de movimento
- Matriz cruzada conta x movimento
- Análise de interações digitais
- Relatório de qualidade dos dados
- Insights e recomendações automatizadas

**Execução:**
```bash
python notebooks/dashboard.py
```

**Saídas geradas:**
- `data_lake/delivery/relatorios_negocio/relatorio_por_tipo_conta.csv`
- `data_lake/delivery/relatorios_negocio/relatorio_por_tipo_movimento.csv`
- `data_lake/delivery/relatorios_negocio/matriz_conta_movimento.csv`
- `data_lake/delivery/relatorios_negocio/relatorio_interacoes.csv`

---

### 5. Módulo de Qualidade (`etl/utils/quality.py`)

Módulo para análise e logging de qualidade de dados.

**Métricas calculadas:**
- Percentual de valores nulos por coluna
- Percentual de registros duplicados
- Total de registros
- Quality Score (0-100)

**Funções principais:**

| Função | Descrição |
|--------|-----------|
| `analyze_pandas_quality()` | Analisa qualidade de DataFrame Pandas |
| `log_quality_report()` | Loga relatório formatado no console |
| `save_quality_report()` | Salva métricas em CSV |

---

### 4. Scripts SQL (`rdbms_scripts/`)

#### DDL.sql - Estrutura do Banco

```sql
-- Tabela de associados (dados pessoais)
CREATE TABLE associados (
    id SERIAL PRIMARY KEY,
    nome VARCHAR(100) NOT NULL,
    sobrenome VARCHAR(100) NOT NULL,
    cpf VARCHAR(14) UNIQUE NOT NULL,
    email VARCHAR(100),
    data_nascimento DATE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Tabela de contas (vinculada a associados)
CREATE TABLE contas (
    id SERIAL PRIMARY KEY,
    id_associado INTEGER REFERENCES associados(id),
    tipo_conta VARCHAR(20) CHECK (tipo_conta IN ('Corrente', 'Poupanca', 'Investimento')),
    agencia VARCHAR(10),
    numero_conta VARCHAR(20) UNIQUE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Tabela de movimentações (vinculada a contas)
CREATE TABLE movimentacoes (
    id SERIAL PRIMARY KEY,
    id_conta INTEGER REFERENCES contas(id),
    tipo_movimento VARCHAR(20),
    valor DECIMAL(10, 2),
    data_movimento TIMESTAMP,
    descricao TEXT
);
```

#### DML.sql - Exemplos de Manipulação

Contém exemplos de:
- `INSERT` para todas as tabelas
- `UPDATE` de dados
- `DELETE` de registros

#### DQL.sql - Consultas Analíticas

Consultas prontas para análise:

| Consulta | Descrição |
|----------|-----------|
| Saldo por conta | Soma de movimentações agrupada por conta |
| Total por tipo de movimento | Agregação de valores por tipo |
| Movimentações inconsistentes | Créditos negativos ou débitos positivos |
| Ranking de associados | Top 10 por volume de transações |
| Movimentações por mês | Série temporal de transações |
| Distribuição por faixa etária | Análise demográfica |

---

### 5. Scripts Auxiliares (`scripts/`)

Scripts PowerShell para facilitar operações de desenvolvimento no Windows.

| Script | Comando | Descrição |
|--------|---------|-----------|
| `lint.ps1` | `.\scripts\lint.ps1` | Executa Ruff check com auto-fix |
| `format.ps1` | `.\scripts\format.ps1` | Formata código com Ruff |
| `check.ps1` | `.\scripts\check.ps1` | Executa lint + format |
| `test.ps1` | `.\scripts\test.ps1` | Executa pytest |
| `run_pipeline.ps1` | `.\scripts\run_pipeline.ps1` | Execução automatizada completa |

**Script de Execução Automatizada (`run_pipeline.ps1`):**

```powershell
# Execução completa (verifica Docker, gera dados, executa pipeline)
.\scripts\run_pipeline.ps1

# Pular verificação de Docker
.\scripts\run_pipeline.ps1 -SkipDocker

# Gerar novos dados sintéticos
.\scripts\run_pipeline.ps1 -GenerateData
```

---

### 6. Docker Compose (`docker-compose.yml`)

Infraestrutura containerizada com:

| Serviço | Container | Porta Host | Porta Container |
|---------|-----------|------------|-----------------|
| PostgreSQL | `sicoop_postgres` | 5433 | 5432 |
| MongoDB | `sicoop_mongo` | 27018 | 27017 |

**Credenciais padrão:**
- **User**: `admin`
- **Password**: `password123`
- **Database (PG)**: `sicoop_db`

**Comandos:**
```bash
# Iniciar serviços
docker-compose up -d

# Verificar status
docker-compose ps

# Ver logs
docker-compose logs -f

# Parar serviços
docker-compose down

# Remover volumes (limpar dados)
docker-compose down -v
```

---

### 7. CI/CD (`.github/workflows/lint.yml`)

Pipeline de integração contínua que executa em push/PR para branches `main` e `sandbox`:

1. Checkout do código
2. Instalação do `uv`
3. Setup do Python
4. Instalação de dependências
5. Execução do Ruff Linter
6. Verificação de formatação

---

## Instruções de Execução

### Pré-requisitos

- **Docker** e **Docker Compose**
- **Python 3.12+**
- **Java JDK 11 ou 17** (para PySpark)
- **uv** (recomendado) ou pip

### Passo a Passo

#### 1. Clone o repositório
```bash
git clone <url-do-repositorio>
cd desafio_tecnico_vac
```

#### 2. Instale as dependências Python
```bash
# Com uv (recomendado)
uv sync

# Ou com pip
pip install -e .
```

#### 3. Inicie a infraestrutura
```bash
docker-compose up -d
```

#### 4. Aguarde os containers ficarem saudáveis
```bash
docker-compose ps
# Verifique se STATUS mostra "healthy"
```

#### 5. Gere os dados sintéticos
```bash
python data_generator/generate_data.py
```

#### 6. Execute o pipeline ETL
```bash
python etl/jobs/pipeline.py
```

#### 7. Verifique os resultados
```bash
# Estrutura do Data Lake gerado
ls data_lake/

# Conteúdo do CSV final
cat data_lake/delivery/relatorio_final/*.csv
```

---

## Testes

### Executar todos os testes
```powershell
.\scripts\test.ps1
```

### Executar teste específico
```powershell
.\scripts\test.ps1 etl/tests/test_pipeline.py::test_transform_silver_anonymization_and_suspicious
```

### Verificar cobertura (requer pytest-cov)
```bash
uv run pytest etl/tests --cov=etl --cov-report=html
```

---

## Decisões Técnicas

### 1. Escolha do PySpark local (sem Databricks)

**Justificativa**: Para demonstrar conhecimento técnico sem dependência de infraestrutura cloud, optei por executar o Spark localmente. A solução é facilmente portável para Databricks.

### 2. Arquitetura em Camadas (Medallion)

**Justificativa**: Padrão amplamente adotado em Data Lakes modernos:
- **Silver**: Dados limpos e validados
- **Gold**: Agregações prontas para consumo
- **Delivery**: Formato acessível para áreas de negócio

### 3. Anonimização com SHA-256

**Justificativa**: Hash criptográfico irreversível que atende requisitos LGPD. Permite joins por hash sem expor dados sensíveis.

### 4. Delta Lake com Particionamento

**Justificativa**: 
- Suporte a ACID transactions e time travel
- Versionamento automático de dados
- Particionamento por `tipo_conta` melhora performance de filtros
- Compatível com Parquet (leitura retrocompatível)

### 5. Geração de Dados Sujos Intencionais

**Justificativa**: Simula cenário real onde dados de produção contêm inconsistências. Permite demonstrar validações de qualidade.

### 6. Docker para Infraestrutura

**Justificativa**: Ambiente reproduzível e isolado. Evita conflitos com instalações locais.

### 7. uv como Gerenciador de Pacotes

**Justificativa**: Significativamente mais rápido que pip, com resolução de dependências determinística.

### 8. Ruff para Linting

**Justificativa**: Substitui flake8 + black + isort em uma única ferramenta, com performance superior.

---

## Funcionalidades Implementadas

### Requisitos Obrigatórios ✅

| Requisito | Status | Implementação |
|-----------|--------|---------------|
| Modelagem (Associado, Conta, Movimentação) | ✅ | DDL.sql, generate_data.py |
| PostgreSQL + MongoDB | ✅ | docker-compose.yml |
| Pipeline ETL com PySpark | ✅ | pipeline.py |
| Leitura de SQL e MongoDB | ✅ | extract_relational_data(), extract_mongo_records() |
| Transformações (agregações, anonimização, validações) | ✅ | transform_silver(), create_gold_layer() |
| CSV parametrizável | ✅ | output_path parameter |
| Parquet/Delta Lake | ✅ | Delta Lake habilitado |
| Validações de integridade | ✅ | is_suspicious flag |
| Anonimização LGPD | ✅ | SHA-256 (CPF, Nome) |
| Logs de qualidade | ✅ | quality.py, quality_report.csv |
| README documentado | ✅ | Este arquivo |
| Visão analítica para negócio | ✅ | dashboard.py |
| Testes unitários | ✅ | 5 testes em test_pipeline.py |
| Docker | ✅ | docker-compose.yml |
| Script de execução automatizada | ✅ | run_pipeline.ps1 |

### Bônus Implementados ✅

| Bônus | Status | Implementação |
|-------|--------|---------------|
| Dashboard com estatísticas | ✅ | notebooks/dashboard.py |
| Versionamento de dados (Delta Lake) | ✅ | delta-spark 3.1.0 |

---

## Pontos de Melhoria

### Curto Prazo

1. **Gráficos visuais no dashboard**: Adicionar matplotlib/plotly para visualizações gráficas.

2. **Testes de integração**: Testes end-to-end com containers de teste.

3. **Validações mais robustas**: Regras de negócio adicionais (limites de valores, etc).

### Médio Prazo

4. **Orquestração com Airflow/Prefect**: Scheduling e monitoramento do pipeline.

5. **Schema Registry**: Versionamento de schemas com evolução controlada.

6. **Data Catalog**: Documentação automatizada dos datasets.

### Longo Prazo

7. **Migração para Cloud**: Databricks, AWS Glue ou GCP Dataproc.

8. **Streaming**: Processamento em tempo real com Spark Structured Streaming.

9. **ML Pipeline**: Integração com MLflow para modelos preditivos.

---

## Dificuldades Encontradas

### 1. Configuração do Spark no Windows

**Problema**: O Spark requer `winutils.exe` e `hadoop.dll` para operações de I/O no Windows.

**Solução**: Implementei download automático das dependências no `setup_windows_environment()`, configurando `HADOOP_HOME` e `PATH` dinamicamente.

### 2. Conflito de Portas

**Problema**: PostgreSQL padrão usa porta 5432, que pode conflitar com instalação local.

**Solução**: Mapeamento para porta 5433 no host via Docker Compose.

### 3. Firewall e Spark Driver

**Problema**: Spark usa portas aleatórias que podem ser bloqueadas pelo firewall do Windows.

**Solução**: Configuração de portas fixas (`spark.blockManager.port`, `spark.driver.port`) e bind em `127.0.0.1`.

### 4. Encoding de Caracteres

**Problema**: Nomes brasileiros com acentos podem causar problemas de encoding.

**Solução**: Faker configurado com locale `pt_BR` e UTF-8 em todas as conexões.

### 5. Incompatibilidade PySpark 4.x com mongo-spark-connector

**Problema**: O conector oficial do MongoDB para Spark não é compatível com PySpark 4.x.

**Solução**: Abordagem híbrida - extração via PyMongo e processamento com Pandas para dados do MongoDB, mantendo Spark para PostgreSQL.

### 6. Python Worker Crashes no Windows

**Problema**: Operações como `toPandas()` e `collect()` causavam crashes do Python worker.

**Solução**: 
- Downgrade para PySpark 3.5.x
- Desabilitar Arrow (`spark.sql.execution.arrow.pyspark.enabled=false`)
- Usar `df.take()` em vez de `df.collect()` para previews

---

## Autor

**Axel Patrick Chepanski Gonzaga**

---

## Licença

Este projeto foi desenvolvido como parte de um desafio técnico e é de uso exclusivo para avaliação.
