# Dockerfile para o Pipeline ETL - SiCooperative
# Imagem com Python, Java e Spark pré-configurados

FROM python:3.12-slim-bookworm

# Metadados
LABEL maintainer="Axel Patrick Chepanski Gonzaga"
LABEL description="Pipeline ETL com PySpark e Delta Lake"

# Variáveis de ambiente
# Nota: Não defini SPARK_HOME porque aqui é isado o PySpark standalone (via pip)
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3

# Instalar dependências do sistema (Java, wget, etc.)
RUN apt-get update && apt-get install -y --no-install-recommends \
    default-jdk-headless \
    wget \
    curl \
    procps \
    && rm -rf /var/lib/apt/lists/* \
    && java -version

# Criar diretório de trabalho
WORKDIR /app

# Copiar arquivos de dependências primeiro (cache de build)
COPY pyproject.toml ./

# Instalar dependências Python diretamente (sem editable install)
RUN pip install --no-cache-dir \
    "Faker>=22.5.1" \
    "psycopg2-binary>=2.9.9" \
    "pymongo>=4.6.1" \
    "pandas>=2.2.0" \
    "pyspark>=3.5.0,<4.0.0" \
    "delta-spark>=3.1.0" \
    "python-dotenv>=1.2.1" \
    "pyarrow>=15.0.0"

# Copiar código fonte
COPY etl/ ./etl/
COPY data_generator/ ./data_generator/
COPY rdbms_scripts/ ./rdbms_scripts/

# Criar diretórios para o Data Lake
RUN mkdir -p data_lake/bronze data_lake/silver data_lake/gold data_lake/delivery data_lake/quality

# Volume para persistência dos dados
VOLUME ["/app/data_lake"]

# Comando padrão
CMD ["python", "-m", "etl.jobs.pipeline", "--output-path", "data_lake"]
