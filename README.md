# Pipeline ETL - SiCooperative LTDA

Pipeline de dados para consolidação de informações de associados, contas e movimentações financeiras em um Data Lake estruturado, utilizando arquitetura Medallion (Bronze/Silver/Gold) e processamento distribuído com PySpark para o Desafio Técnico Vertical e Associação de Contas.
df.sdlgmsdkjngsdjibgn
---

## Sumário

- [Visão Geral](#visão-geral)
- [Arquitetura](#arquitetura)
- [Tecnologias](#tecnologias)
- [Estrutura do Projeto](#estrutura-do-projeto)
- [Modelagem de Dados](#modelagem-de-dados)
- [Decisões Técnicas](#decisões-técnicas)
- [Instalação e Execução](#instalação-e-execução)
- [Testes](#testes)
- [Pontos de Melhoria](#pontos-de-melhoria)

---

## Visão Geral

Este projeto implementa um pipeline ETL completo para modernização da arquitetura de dados da SiCooperative LTDA, consolidando dados de múltiplas fontes (PostgreSQL e MongoDB) em um Data Lake com garantias de:

- **Qualidade**: Validações de integridade e métricas de qualidade
- **Segurança**: Anonimização de dados sensíveis conforme LGPD
- **Escalabilidade**: Processamento distribuído com PySpark
- **Versionamento**: Delta Lake para controle de versões e ACID transactions

---

## Arquitetura

A solução segue o padrão Medallion Architecture, organizando dados em camadas progressivamente refinadas:

```mermaid
graph TB
    subgraph Sources["Fontes de Dados"]
        PG[(PostgreSQL)]
        MONGO[(MongoDB)]
        
        PG --> ASSOC[associados]
        PG --> CONTAS[contas]
        PG --> MOVS[movimentacoes]
        MONGO --> INTER[interacoes<br/>logs de usuários]
    end
    
    subgraph ETL["Pipeline ETL - PySpark"]
        EXTRACT[EXTRACT<br/>Bronze Layer]
        TRANSFORM[TRANSFORM<br/>Silver Layer]
        LOAD[LOAD<br/>Gold/Delivery]
        
        EXTRACT --> TRANSFORM
        TRANSFORM --> LOAD
    end
    
    subgraph DataLake["Data Lake"]
        SILVER[Silver<br/>Delta Lake<br/>Particionado]
        GOLD[Gold<br/>Delta Lake<br/>Agregações]
        DELIVERY[Delivery<br/>CSV<br/>Relatórios]
        QUALITY[Quality<br/>CSV<br/>Métricas]
    end
    
    Sources --> EXTRACT
    LOAD --> SILVER
    LOAD --> GOLD
    LOAD --> DELIVERY
    LOAD --> QUALITY
```

### Camadas do Data Lake

| Camada | Formato | Propósito | Particionamento |
|--------|---------|-----------|-----------------|
| **Silver** | Delta Lake | Dados limpos, anonimizados e validados | `tipo_conta` |
| **Gold** | Delta Lake | Agregações analíticas para consumo | - |
| **Delivery** | CSV | Relatórios para área de negócio | - |
| **Quality** | CSV | Métricas de qualidade de dados | - |

### Fluxo do Pipeline

```mermaid
flowchart TB
    subgraph Extract["Extract"]
        PG_READ[Leitura PostgreSQL<br/>via JDBC]
        MONGO_READ[Leitura MongoDB<br/>via PyMongo]
    end
    
    subgraph TransformPG["Transform - PostgreSQL (Spark)"]
        JOIN[Join Relacional<br/>mov ↔ contas ↔ assoc]
        ANON_PG[Anonimização<br/>SHA-256 CPF/Nome]
        VALID[Validação<br/>Transações Suspeitas]
        AGG_PG[Agregações<br/>tipo_conta/movimento]
    end
    
    subgraph TransformMongo["Transform - MongoDB (Pandas)"]
        ANON_MONGO[Anonimização<br/>SHA-256 CPF]
        AGG_MONGO[Agregações<br/>acao/plataforma]
    end
    
    subgraph Load["Load"]
        WRITE_SILVER[Silver<br/>Delta Lake]
        WRITE_GOLD[Gold<br/>Delta Lake]
        WRITE_MONGO_SILVER[MongoDB Silver<br/>Parquet]
        WRITE_MONGO_GOLD[MongoDB Gold<br/>Parquet]
        WRITE_CSV[Delivery<br/>CSV]
        WRITE_QUALITY[Quality<br/>CSV]
    end
    
    PG_READ --> JOIN
    JOIN --> ANON_PG
    ANON_PG --> VALID
    VALID --> AGG_PG
    VALID --> WRITE_SILVER
    AGG_PG --> WRITE_GOLD
    AGG_PG --> WRITE_CSV
    VALID --> WRITE_QUALITY
    
    MONGO_READ --> ANON_MONGO
    ANON_MONGO --> AGG_MONGO
    ANON_MONGO --> WRITE_MONGO_SILVER
    AGG_MONGO --> WRITE_MONGO_GOLD
    
    style PG_READ fill:#1976d2,color:#fff
    style MONGO_READ fill:#1976d2,color:#fff
    style JOIN fill:#f57c00,color:#fff
    style ANON_PG fill:#f57c00,color:#fff
    style VALID fill:#f57c00,color:#fff
    style AGG_PG fill:#f57c00,color:#fff
    style ANON_MONGO fill:#f57c00,color:#fff
    style AGG_MONGO fill:#f57c00,color:#fff
    style WRITE_SILVER fill:#388e3c,color:#fff
    style WRITE_GOLD fill:#388e3c,color:#fff
    style WRITE_MONGO_SILVER fill:#388e3c,color:#fff
    style WRITE_MONGO_GOLD fill:#388e3c,color:#fff
    style WRITE_CSV fill:#388e3c,color:#fff
    style WRITE_QUALITY fill:#388e3c,color:#fff
```

O pipeline processa dados em três estágios principais, com fluxos distintos para PostgreSQL e MongoDB:

**Fluxo PostgreSQL (Spark):**
1. **Extract**: Leitura via JDBC
2. **Transform**: Joins relacionais, anonimização SHA-256, validações de integridade e agregações
3. **Load**: Persistência em Delta Lake (Silver/Gold) e CSV

**Fluxo MongoDB (Pandas):**
1. **Extract**: Leitura via PyMongo
2. **Transform**: Anonimização SHA-256 e agregações (processamento com Pandas)
3. **Load**: Persistência em Parquet (Silver/Gold)

---

## Tecnologias

| Categoria | Tecnologia | Versão | Motivação |
|-----------|------------|--------|-----------|
| **Linguagem** | Python | 3.12+ | Ecossistema maduro para engenharia de dados |
| **Processamento** | PySpark | 3.5.x | Processamento distribuído, compatível com Databricks |
| **Data Lake** | Delta Lake | 3.1.0+ | ACID transactions, time travel, versionamento |
| **Banco Relacional** | PostgreSQL | 13 | ACID compliant, amplamente adotado |
| **Banco NoSQL** | MongoDB | 5.0 | Armazenamento de logs semiestruturados |
| **Containerização** | Docker Compose | - | Ambiente reproduzível e isolado |
| **Gerenciador** | uv | latest | 10-100x mais rápido que pip, lock file determinístico |
| **Qualidade** | Ruff | 0.1.0+ | Linter + formatter em uma única ferramenta |
| **Testes** | pytest | 8.0.0+ | Framework padrão da indústria |
| **CI/CD** | GitHub Actions | - | Automação de lint e testes em PR/push |

---

## Estrutura do Projeto

```
desafio_tecnico_vac/
│
├── .github/workflows/          # CI/CD pipelines
│   ├── lint.yml                # Lint e formatação
│   └── test.yml                # Execução de testes
│
├── data_generator/              # Geração de dados sintéticos
│   └── generate_data.py
│
├── data_lake/                  # Saída do pipeline
│   ├── silver/                 # Dados limpos (Delta Lake)
│   ├── gold/                   # Agregações (Delta Lake)
│   ├── delivery/               # Relatórios CSV
│   └── quality/                # Métricas de qualidade
│
├── etl/
│   ├── jobs/                   # Módulos do pipeline
│   │   ├── extraction.py       # Extração (Bronze)
│   │   ├── transformation.py   # Transformações (Silver/Gold)
│   │   ├── load.py             # Persistência
│   │   └── pipeline.py         # Orquestração
│   ├── tests/                  # Testes unitários
│   │   ├── test_pipeline.py
│   │   ├── test_transformation.py
│   │   └── test_anonymization.py
│   └── utils/                   # Utilitários
│       ├── connections.py       # Gerenciamento de conexões
│       ├── spark_config.py      # Configuração Spark
│       ├── logging.py           # Logging estruturado
│       └── quality.py           # Análise de qualidade
│
├── notebooks/
│   ├── dashboard.ipynb          # 📊 Dashboard interativo (Jupyter)
│   └── dashboard.py             # Dashboard versão script
│
├── scripts/                    # Scripts multiplataforma
│   ├── run_pipeline.ps1/.sh    # Execução completa do pipeline
│   ├── test.ps1/.sh            # Execução de testes
│   ├── lint.ps1/.sh            # Verificação de lint (ruff check)
│   ├── format.ps1/.sh          # Formatação de código (ruff format)
│   ├── check.ps1/.sh           # Lint + format combinados
│   └── detect_env.sh           # Detecção de ambiente (Linux/Mac)
│
├── docs/                       # Documentação
│   ├── architecture.mmd        # Diagrama de arquitetura
│   ├── data_model.mmd          # Modelo de dados
│   ├── dashboard.html          # Dashboard (HTML) gerado a partir do notebook.
│   └── pipeline_flow.mmd       # Fluxo do pipeline
│
├── rdbms_scripts/              # Scripts SQL
│   ├── DDL.sql
│   ├── DML.sql
│   └── DQL.sql
│
├── docker-compose.yml          # Infraestrutura (PostgreSQL + MongoDB)
├── pyproject.toml              # Dependências e configuração do projeto
├── uv.lock                     # Lock file de dependências (uv)
├── .env.example                # Exemplo de variáveis de ambiente
└── README.md                   # Este arquivo
```

---

## Modelagem de Dados

### Modelo Relacional (PostgreSQL)

```mermaid
erDiagram
    associados ||--o{ contas : "possui"
    contas ||--o{ movimentacoes : "tem"
    
    associados {
        int id PK
        string nome
        string sobrenome
        string cpf UK
        string email
        date data_nascimento
        timestamp created_at
    }
    
    contas {
        int id PK
        int id_associado FK
        string tipo_conta
        string agencia
        string numero_conta UK
        timestamp created_at
    }
    
    movimentacoes {
        int id PK
        int id_conta FK
        string tipo_movimento
        decimal valor
        timestamp data_movimento
        text descricao
    }
```

**Entidades principais:**

- **associados**: Dados pessoais dos associados
- **contas**: Contas vinculadas aos associados (Corrente, Poupança, Investimento)
- **movimentacoes**: Transações financeiras por conta

**Tipos de movimento:**
- `Credito`, `Debito`, `PIX_Enviado`, `PIX_Recebido`, `Boleto`

### Estrutura MongoDB

Coleção `interacoes` armazena logs de interação dos usuários:

```json
{
  "usuario_cpf": "123.456.789-00",
  "acao": "login | logout | view_statement | transfer_error | update_profile",
  "plataforma": "iOS | Android | Web",
  "timestamp": "2025-01-15T10:30:00Z",
  "detalhes": {
    "ip": "192.168.1.1",
    "session_id": "uuid-v4"
  }
}
```

---

## Decisões Técnicas

### 1. Arquitetura Modular

**Motivação**: Separação clara de responsabilidades facilita manutenção, testes e evolução do código.

**Implementação**: Pipeline dividido em módulos especializados:
- `extraction.py`: Isolamento da lógica de extração
- `transformation.py`: Centralização de regras de negócio
- `load.py`: Abstração da persistência
- `pipeline.py`: Orquestração de alto nível

**Benefícios**: Testabilidade, reutilização e extensibilidade sem impacto em módulos existentes.

### 2. PySpark Local vs. Databricks

**Motivação**: O desafio sugere "PySpark no Databricks **ou outro framework de processamento distribuído**". Optei por executar o **PySpark localmente** pelos seguintes motivos:

1. **Portabilidade**: Qualquer pessoa pode executar o projeto sem necessidade de conta Databricks ou custos de cloud
2. **Mesma Engine**: O Databricks utiliza Apache Spark internamente. O código PySpark escrito aqui é **100% compatível** com Databricks
3. **Foco na Lógica**: O desafio avalia a capacidade de construir pipelines ETL robustos, não a familiaridade com uma plataforma específica
4. **Delta Lake Incluído**: Utilizamos `delta-spark`, a mesma tecnologia de versionamento de dados usada no Databricks

**Implementação**: Spark local com configurações específicas para Windows (download automático de `winutils.exe` e `hadoop.dll`, configuração de portas fixas).

**Migração para Databricks**: Para migrar este projeto para Databricks, basta:
1. Criar um cluster com Spark 3.5+
2. Fazer upload dos arquivos `etl/` como notebooks ou módulos Python
3. Configurar as conexões (JDBC/MongoDB) via Databricks Secrets
4. Executar `pipeline.py` como job

### 3. Delta Lake para Versionamento

**Motivação**: Necessidade de ACID transactions, time travel e versionamento de dados em um Data Lake.

**Implementação**: Delta Lake 3.1.0 com particionamento por `tipo_conta` na camada Silver.

**Benefícios**: 
- Rollback de transações incorretas
- Auditoria de mudanças
- Compatibilidade com Parquet (leitura retrocompatível)

**Comportamento de Sobrescrita**: O pipeline usa `mode("overwrite")`, mas o Delta Lake **preserva o histórico de versões**. Cada execução cria uma nova versão, permitindo consultar dados anteriores via Time Travel.

**Como consultar o histórico de versões:**

```python
# Iniciar sessão Spark com Delta Lake
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("DeltaHistory") \
    .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.1.0") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

# Ver histórico de versões
from delta.tables import DeltaTable
dt = DeltaTable.forPath(spark, "data_lake/silver/movimentacoes")
dt.history().show()

# Consultar versão específica (ex: versão 0 = primeira execução)
df_v0 = spark.read.format("delta").option("versionAsOf", 0).load("data_lake/silver/movimentacoes")

# Consultar por timestamp
df_antigo = spark.read.format("delta").option("timestampAsOf", "2026-01-15").load("data_lake/silver/movimentacoes")

# Restaurar versão anterior (rollback)
dt.restoreToVersion(0)
```

### 4. Anonimização SHA-256

**Motivação**: Conformidade com LGPD, permitindo joins por hash sem expor dados sensíveis.

**Implementação**: Hash determinístico de CPF e nome completo usando SHA-256.

**Considerações**: Hash irreversível, mas determinístico (mesmo CPF sempre gera mesmo hash), permitindo análises agregadas sem exposição de dados pessoais.

### 5. Abordagem Híbrida para MongoDB

**Motivação**: Limitações de compatibilidade e complexidade de configuração do conector oficial MongoDB-Spark.

**Implementação**: Extração via PyMongo + processamento com Pandas, mantendo Spark apenas para dados relacionais.

**Trade-off**: Perda de paralelismo nativo do Spark para MongoDB, mas garantia de funcionamento e facilidade de manutenção.

### 6. Geração de Dados Sintéticos com Inconsistências

**Motivação**: Simular cenário real onde dados de produção contêm inconsistências, permitindo demonstrar validações de qualidade.

**Implementação**: 5% das transações geradas intencionalmente com valores inconsistentes (ex: créditos negativos).

**Benefício**: Validação end-to-end do pipeline de qualidade.

### 7. Scripts Multiplataforma

**Motivação**: Garantir portabilidade entre Windows, Linux e macOS.

**Implementação**: Scripts PowerShell (`.ps1`) e Bash (`.sh`) com detecção automática de ambiente.

**Benefício**: Experiência consistente independente do sistema operacional.

### 8. uv como Gerenciador de Pacotes

**Motivação**: Performance significativamente superior ao pip, com resolução determinística de dependências.

**Implementação**: `uv sync` para instalação e `uv run` para execução de comandos.

**Benefício**: Instalação rápida e reproduzível entre ambientes.

### 9. Ruff para Qualidade de Código

**Motivação**: Substituir múltiplas ferramentas (flake8, black, isort) por uma única solução mais rápida.

**Implementação**: Ruff configurado no `pyproject.toml` com regras alinhadas ao PEP 8.

**Benefício**: Redução de tempo de CI/CD e consistência de estilo.

---

## Instalação e Execução

### Pré-requisitos

#### Método Docker (Recomendado)

| Ferramenta | Versão Mínima | Link de Instalação |
|------------|---------------|-------------------|
| **Docker** | 20.10+ | [docs.docker.com](https://docs.docker.com/get-docker/) |
| **Docker Compose** | 2.0+ | Incluído no Docker Desktop |

> **Usando Docker, NÃO precisa instalar Python, Java ou qualquer outra dependência!**

#### Método Local (Alternativo) - Requer Python + Java

| Ferramenta | Versão Mínima | Link de Instalação |
|------------|---------------|-------------------|
| **Python** | 3.12+ | [python.org](https://www.python.org/downloads/) |
| **Docker** | 20.10+ | [docs.docker.com](https://docs.docker.com/get-docker/) |
| **Docker Compose** | 2.0+ | Incluído no Docker Desktop |
| **uv** | 0.4+ | [docs.astral.sh/uv](https://docs.astral.sh/uv/getting-started/installation/) |
| **Java JDK** | 11 ou 17 | [adoptium.net](https://adoptium.net/) | Opcional - baixado automaticamente se não encontrado |

⚠️ **Atenção**: O método local pode apresentar problemas em caminhos com espaços ou caracteres especiais (ex: "Área de Trabalho"). Neste caso, use o método Docker.

#### Instalação Rápida das Dependências

<details>
<summary><b>Linux (Ubuntu/Debian)</b></summary>

```bash
# Docker
curl -fsSL https://get.docker.com | sh
sudo usermod -aG docker $USER
# Faça logout e login novamente para aplicar

# uv (gerenciador de pacotes Python)
curl -LsSf https://astral.sh/uv/install.sh | sh

# Java (opcional)
sudo apt install openjdk-17-jdk-headless
```
</details>

<details>
<summary><b>macOS</b></summary>

```bash
# Docker Desktop
brew install --cask docker

# uv
brew install uv

# Java (opcional)
brew install openjdk@17
```
</details>

<details>
<summary><b>Windows</b></summary>

```powershell
# Docker Desktop - baixar de https://docs.docker.com/desktop/install/windows/

# uv
powershell -ExecutionPolicy ByPass -c "irm https://astral.sh/uv/install.ps1 | iex"

# Java (opcional) - baixar de https://adoptium.net/
```
</details>

### Instalação

```bash
# Clone o repositório
git clone <url-do-repositorio>
cd desafio_tecnico_vac

# Configure variáveis de ambiente (opcional - usa valores padrão do docker-compose)
cp .env.example .env

# Instale dependências com uv (recomendado)
uv sync

# Ou com pip
pip install -e .
```

**Nota sobre dependências automáticas:**
- No **Windows**, o `winutils.exe` e `hadoop.dll` são baixados automaticamente na primeira execução
- O **Java** deve estar instalado e configurável via PATH ou JAVA_HOME

### Execução Completa

#### Opção 1: Via Docker (RECOMENDADO)

> ⚠️ **Nota sobre recursos**: A imagem Docker do pipeline é relativamente pesada (~1.5GB) pois inclui Java JDK e PySpark completos. A **primeira execução** pode levar **10-15 minutos** para construir a imagem. Execuções subsequentes são muito mais rápidas (~2 minutos) pois a imagem é cacheada.

**Windows:**
```powershell
.\scripts\run_docker.ps1
```

**Linux/Mac:**
```bash
chmod +x scripts/*.sh
./scripts/run_docker.sh
```

O script irá automaticamente:
1. ✅ Iniciar PostgreSQL e MongoDB
2. ✅ Aguardar os bancos ficarem saudáveis
3. ✅ Criar estrutura e popular dados (se necessário)
4. ✅ Construir a imagem Docker do pipeline (com Java + PySpark)
5. ✅ Executar o pipeline ETL completo
6. ✅ Gerar os arquivos no Data Lake (montados no diretório local)

**Tempo estimado:** 
- **Primeira execução**: 10-15 minutos (download e build da imagem ~1.5GB)
- **Execuções seguintes**: ~2 minutos (imagem cacheada)

---

#### Opção 2: Script Local (Requer Python + Java)

**Windows:**
```powershell
.\scripts\run_pipeline.ps1
```

**Linux/Mac:**
```bash
chmod +x scripts/*.sh
./scripts/run_pipeline.sh
```

#### Opção 2: Passo a Passo Manual

```bash
# 1. Inicie a infraestrutura
docker compose up -d      # Docker Compose V2
# ou: docker-compose up -d  # Docker Compose V1 (legado)

# 2. Aguarde containers ficarem saudáveis (~30 segundos)
docker compose ps

# 3. Gere dados sintéticos
uv run python data_generator/generate_data.py

# 4. Execute o pipeline ETL
uv run python -m etl.jobs.pipeline

# 5. (Opcional) Execute o dashboard analítico
# Via Jupyter Notebook (recomendado - com gráficos interativos):
jupyter notebook notebooks/dashboard.ipynb

# Ou via script Python:
uv run python notebooks/dashboard.py
```

### Verificação dos Resultados

Os dados processados estarão disponíveis em:

- **Silver (Movimentações)**: `data_lake/silver/movimentacoes/` (Delta Lake, particionado por `tipo_conta`)
- **Silver (Interações)**: `data_lake/silver/interacoes/` (Parquet)
- **Gold (Transações)**: `data_lake/gold/analitico_transacoes/` (Delta Lake)
- **Gold (Interações)**: `data_lake/gold/analitico_interacoes/` (Parquet)
- **Delivery**: `data_lake/delivery/relatorio_transacoes/` e `relatorio_interacoes/` (CSV)
- **Quality**: `data_lake/quality/quality_report.csv`

### Acesso Direto aos Bancos de Dados

Para verificar os dados diretamente nos bancos:

**PostgreSQL:**
```bash
# Terminal interativo
docker exec -it sicoop_postgres psql -U admin -d sicoop_db

# Executar scripts SQL do projeto
Get-Content rdbms_scripts/DQL.sql | docker exec -i sicoop_postgres psql -U admin -d sicoop_db  # Windows
docker exec -i sicoop_postgres psql -U admin -d sicoop_db < rdbms_scripts/DQL.sql              # Linux/Mac

# Consulta rápida
docker exec sicoop_postgres psql -U admin -d sicoop_db -c "SELECT COUNT(*) FROM associados;"
```

**MongoDB:**
```bash
# Terminal interativo
docker exec -it sicoop_mongo mongosh -u admin -p password123 --authenticationDatabase admin

# Consultar interações (dentro do mongosh)
use sicoop_logs
db.interacoes.find().limit(5)
db.interacoes.countDocuments()
db.interacoes.aggregate([{$group: {_id: "$acao", count: {$sum: 1}}}])
```

> **Nota**: Os dados do MongoDB estão no database `sicoop_logs`, não `sicoop_db`.

---

## Testes

### Executar Todos os Testes

```bash
# Via script
.\scripts\test.ps1        # Windows
./scripts/test.sh         # Linux/Mac

# Via uv
uv run pytest etl/tests -v

# Via pytest direto
pytest etl/tests -v
```

### Cobertura de Testes

O projeto inclui **31 testes** organizados em três módulos:

- **test_anonymization.py**: 7 testes de anonimização SHA-256 (determinismo, caracteres especiais, valores nulos)
- **test_pipeline.py**: 5 testes do pipeline (schemas, agregações, lógica de transações suspeitas)
- **test_transformation.py**: 19 testes de transformação (joins, validações, agregações MongoDB)

**Nota**: 5 testes que dependem de serialização PySpark complexa são automaticamente ignorados no Windows.

**Executar com cobertura:**
```bash
uv run pytest etl/tests --cov=etl --cov-report=html
```

### Testes no CI/CD

GitHub Actions executa automaticamente os testes em push/PR para branches `main` e `sandbox` (ver `.github/workflows/test.yml`).

---

## Pontos de Melhoria

### Curto Prazo

1. **Visualizações no Dashboard**: Integração com matplotlib/plotly para gráficos interativos
2. **Testes de Integração**: Suíte end-to-end com containers de teste
3. **Validações Expandidas**: Regras de negócio adicionais (limites de valores, frequência de transações)

### Médio Prazo

4. **Orquestração**: Integração com Airflow/Prefect para scheduling e monitoramento
5. **Schema Registry**: Versionamento de schemas com evolução controlada
6. **Data Catalog**: Documentação automatizada dos datasets

### Longo Prazo

7. **Migração Cloud**: Portabilidade para Databricks, AWS Glue ou GCP Dataproc
8. **Streaming**: Processamento em tempo real com Spark Structured Streaming
9. **ML Pipeline**: Integração com MLflow para modelos preditivos

---

## Dificuldades Encontradas

### 1. Compatibilidade PySpark no Windows

**Problema**: O PySpark apresenta problemas de execução no Windows relacionados ao Hadoop/WinUtils e configuração de portas. Erros como `Could not find winutils.exe` e conflitos de porta são comuns.

**Solução**: Implementação de download automático do `winutils.exe` para a versão correta do Hadoop, configuração de portas fixas (`spark.driver.port`, `spark.blockManager.port`) e desabilitação do Arrow (`spark.sql.execution.arrow.pyspark.enabled=false`) para evitar crashes do Python worker. Ver [`spark_config.py`](etl/utils/spark_config.py).

### 2. Conector MongoDB-Spark

**Problema**: O conector oficial `mongodb-spark-connector` apresenta problemas de compatibilidade entre versões do Spark, MongoDB e o próprio conector. A configuração é complexa e requer múltiplos JARs com versões específicas.

**Solução**: Adoção de abordagem híbrida com PyMongo para extração e Pandas para transformação dos dados do MongoDB, mantendo Spark apenas para dados relacionais. Isso simplifica a arquitetura e elimina dependências problemáticas.

### 3. Serialização de Dados no Windows

**Problema**: Erros de serialização (`cloudpickle`, `PicklingError`) ao tentar converter DataFrames Spark com tipos complexos para Pandas no Windows, especialmente ao usar `toPandas()`.

**Solução**: Conversão manual via `df.take()` + `row.asDict()` em vez de `toPandas()` direto para análise de qualidade. Isso contorna os problemas de serialização mantendo a funcionalidade.

### 4. Delta Lake com Particionamento

**Problema**: Conflitos e erros de lock ao sobrescrever dados particionados em Delta Lake no modo local, especialmente quando os diretórios de destino já existem.

**Solução**: Limpeza prévia do diretório de saída antes da escrita com `shutil.rmtree()`, garantindo escrita limpa sem conflitos de estado anterior.

### 5. Configuração de JAVA_HOME

**Problema**: O Spark requer Java instalado e configurado, mas muitos desenvolvedores não têm o JAVA_HOME configurado ou têm versões incompatíveis.

**Solução**: Detecção automática de instalações Java comuns em diretórios padrão do Windows (Program Files, etc.) no `spark_config.py`, com mensagens claras de erro quando Java não é encontrado.

---

## Autores

**Axel Patrick Chepanski Gonzaga**

---

## Licença

Este projeto foi desenvolvido como parte de um desafio técnico e é de uso exclusivo para avaliação.
