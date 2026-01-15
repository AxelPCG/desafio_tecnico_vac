# Desafio Técnico - ETL com PySpark

## 📋 Descrição

Projeto de ETL (Extract, Transform, Load) utilizando PySpark para processamento de dados de múltiplas fontes.

## 📁 Estrutura do Projeto

```
project-root/
│
├── data_generator/      # Scripts para criar dados fake (Source 1)
├── docker-compose.yml   # Postgres, MongoDB, Jupyter/Spark
├── etl/                 # Código PySpark
│   ├── jobs/            # Scripts de ingestão e transformação
│   ├── tests/           # Testes unitários 
│   └── utils/           # Funções auxiliares (logs, conexões)
├── notebooks/           # Para exploração e Dashboard bônus
├── README.md            # Documentação técnica
└── requirements.txt     # Dependências Python
```

## 🚀 Como Usar

### Pré-requisitos

- Docker e Docker Compose
- Python 3.12+
- [uv](https://github.com/astral-sh/uv) (gerenciador de pacotes Python)

### Instalação

1. Clone o repositório
2. Instale as dependências com uv:
   ```bash
   uv sync
   ```
   Ou, se não tiver uv instalado:
   ```bash
   pip install -r requirements.txt
   ```
3. Inicie os serviços com Docker Compose:
   ```bash
   docker-compose up -d
   ```

### Comandos de Desenvolvimento

#### Lint e Formatação

Se o `uv` estiver no PATH:
```bash
uv run ruff check . --fix
uv run ruff format .
```

**Se o `uv` não estiver disponível no terminal integrado** (como no Cursor/VS Code), use uma das opções abaixo:

**Opção 1: Usar Python do venv diretamente**
```powershell
.\.venv\Scripts\python.exe -m ruff check . --fix
.\.venv\Scripts\python.exe -m ruff format .
```

**Opção 2: Usar scripts PowerShell**
```powershell
.\scripts\lint.ps1
.\scripts\format.ps1
.\scripts\check.ps1  # Executa lint e format juntos
```

**Opção 3: Usar Makefile (requer Make instalado)**
```bash
make lint
make format
make check
```

## 📝 Notas

- Os notebooks estão disponíveis na pasta `notebooks/` para exploração de dados e criação de dashboards
- Os scripts de ETL estão localizados em `etl/jobs/`
- Testes unitários podem ser executados a partir de `etl/tests/`
