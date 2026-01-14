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
- Python 3.x

### Instalação

1. Clone o repositório
2. Instale as dependências:
   ```bash
   pip install -r requirements.txt
   ```
3. Inicie os serviços com Docker Compose:
   ```bash
   docker-compose up -d
   ```

## 📝 Notas

- Os notebooks estão disponíveis na pasta `notebooks/` para exploração de dados e criação de dashboards
- Os scripts de ETL estão localizados em `etl/jobs/`
- Testes unitários podem ser executados a partir de `etl/tests/`
