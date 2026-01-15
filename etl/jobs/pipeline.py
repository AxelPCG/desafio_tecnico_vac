"""
Filename: pipeline.py
Author: Axel Patrick Chepanski Gonzaga
Description: Pipeline ETL Sênior usando PySpark.
    - Extrai dados do Postgres e MongoDB.
    - Transforma (Bronze -> Silver) com anonimização e Data Quality.
    - Carrega (Silver -> Gold) em Parquet e CSV.
"""

import logging
import os
import shutil
from typing import Dict

from dotenv import load_dotenv
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    concat,
    count,
    current_timestamp,
    lit,
    sha2,
    sum as _sum,
    when,
)

# Carrega variáveis de ambiente
load_dotenv()

# Configuração de Logs
logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

# Configurações de Banco (Mesmos defaults do generator)
PG_HOST = os.getenv("POSTGRES_HOST", "localhost")
PG_PORT = os.getenv("POSTGRES_PORT", "5433")
PG_DB = os.getenv("POSTGRES_DB", "sicoop_db")
PG_USER = os.getenv("POSTGRES_USER", "admin")
PG_PASS = os.getenv("POSTGRES_PASSWORD", "password123")
PG_URL = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"

# Configuração Mongo
MONGO_HOST = os.getenv("MONGO_HOST", "localhost")
MONGO_PORT = os.getenv("MONGO_PORT", "27018")
MONGO_USER = os.getenv("MONGO_USER", "admin")
MONGO_PASS = os.getenv("MONGO_PASSWORD", "password123")
# Importante: O conector Spark precisa da URI completa
MONGO_URI = (
    f"mongodb://{MONGO_USER}:{MONGO_PASS}@{MONGO_HOST}:{MONGO_PORT}/"
    "sicoop_logs.interacoes?authSource=admin"
)


def get_spark_session(app_name: str = "SicoopETL") -> SparkSession:
    """Inicializa a SparkSession com os drivers necessários."""
    logger.info("Iniciando Spark Session e baixando drivers (pode demorar)...")

    # Pacotes Maven necessários para conectar no Postgres e Mongo
    # Postgres: org.postgresql:postgresql:42.6.0
    # Mongo: org.mongodb.spark:mongo-spark-connector_2.12:10.2.1
    packages = [
        "org.postgresql:postgresql:42.6.0",
        "org.mongodb.spark:mongo-spark-connector_2.12:10.2.1"
    ]

    return (
        SparkSession.builder.appName(app_name)
        .config("spark.jars.packages", ",".join(packages))
        # Configuração necessária para o Mongo Connector
        .config("spark.mongodb.read.connection.uri", MONGO_URI)
        .config("spark.mongodb.write.connection.uri", MONGO_URI)
        # Otimização local
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def extract_relational_data(spark: SparkSession) -> Dict[str, DataFrame]:
    """Extrai tabelas do PostgreSQL (Camada Bronze)."""
    logger.info("Extraindo dados do PostgreSQL...")

    tables = ["associados", "contas", "movimentacoes"]
    dfs = {}

    for table in tables:
        logger.info(f"Lendo tabela: {table}")
        dfs[table] = (
            spark.read.format("jdbc")
            .option("url", PG_URL)
            .option("dbtable", table)
            .option("user", PG_USER)
            .option("password", PG_PASS)
            .option("driver", "org.postgresql.Driver")
            .load()
        )
    return dfs


def extract_nosql_data(spark: SparkSession) -> DataFrame:
    """Extrai logs do MongoDB (Camada Bronze)."""
    logger.info("Extraindo dados do MongoDB...")
    # O formato mudou nas versões recentes do conector (v10+) para "mongodb"
    df = spark.read.format("mongodb").load()
    return df


def transform_silver(dfs: Dict[str, DataFrame]) -> DataFrame:
    """Aplica regras de negócio, limpeza e anonimização (Camada Silver)."""
    logger.info("Iniciando transformações da Camada Silver...")

    df_assoc = dfs["associados"]
    df_contas = dfs["contas"]
    df_movs = dfs["movimentacoes"]

    # 1. Join das tabelas (Associado -> Conta -> Movimentação)
    # Usamos inner join pois queremos analisar movimentações de contas ativas
    df_joined = (
        df_movs.alias("m")
        .join(df_contas.alias("c"), col("m.id_conta") == col("c.id"), "inner")
        .join(df_assoc.alias("a"), col("c.id_associado") == col("a.id"), "inner")
    )

    # 2. Regra de Qualidade e Segurança (Anonimização)
    # Mascaramos CPF e Nome usando SHA256 para cumprir LGPD
    # Mantemos o ID original para referência interna, se necessário
    df_silver = df_joined.withColumn(
        "cpf_hash", sha2(col("a.cpf"), 256)
    ).withColumn(
        "nome_hash", sha2(concat(col("a.nome"), lit(" "), col("a.sobrenome")), 256)
    )

    # 3. Validação de Integridade (Dados Sujos)
    # Regra: Movimentação de CRÉDITO não deve ser negativa.
    # Criamos uma flag 'is_suspicious' ao invés de dropar, para auditoria.
    df_silver = df_silver.withColumn(
        "is_suspicious",
        when(
            (col("tipo_movimento") == "Credito") & (col("valor") < 0), lit(True)
        ).otherwise(lit(False))
    )

    # Selecionar e renomear colunas finais para a camada Silver
    final_df = df_silver.select(
        col("m.id").alias("movimentacao_id"),
        col("a.id").alias("associado_id"),
        col("cpf_hash"),
        col("nome_hash"),
        col("c.tipo_conta"),
        col("c.agencia"),
        col("c.numero_conta"),
        col("m.tipo_movimento"),
        col("m.valor"),
        col("m.data_movimento"),
        col("m.descricao"),
        col("is_suspicious"),
        current_timestamp().alias("processed_at")
    )

    return final_df


def create_gold_layer(df_silver: DataFrame) -> DataFrame:
    """Cria agregações para análise de negócio (Camada Gold)."""
    logger.info("Criando agregações da Camada Gold...")

    # Exemplo: Saldo Movimentado por Tipo de Conta e Movimento (Excluindo suspeitos)
    df_gold = (
        df_silver.filter(col("is_suspicious") == False)
        .groupBy("tipo_conta", "tipo_movimento")
        .agg(
            _sum("valor").alias("valor_total"),
            avg("valor").alias("valor_medio"),
            count("movimentacao_id").alias("qtd_transacoes")
        )
        .orderBy("tipo_conta", "tipo_movimento")
    )

    return df_gold


def load_data(df_silver: DataFrame, df_gold: DataFrame, output_path: str = "data_lake"):
    """Escreve os dados transformados em disco."""
    logger.info(f"Escrevendo dados em: {output_path}")

    # Limpa diretório de saída para garantir idempotência em testes locais
    if os.path.exists(output_path):
        try:
            shutil.rmtree(output_path)
        except OSError as e:
            logger.warning(f"Não foi possível limpar diretório {output_path}: {e}")

    # 1. Salvar Silver (Particionado por Data ou Tipo de Conta) - Parquet
    (
        df_silver.write.mode("overwrite")
        .partitionBy("tipo_conta")
        .parquet(f"{output_path}/silver/movimentacoes")
    )
    logger.info("Camada Silver salva (Parquet).")

    # 2. Salvar Gold (Analítico) - Parquet e CSV (para o cliente)
    (
        df_gold.write.mode("overwrite")
        .parquet(f"{output_path}/gold/analitico_transacoes")
    )

    # CSV Único para entrega (coalesce(1))
    (
        df_gold.coalesce(1)
        .write.mode("overwrite")
        .option("header", "true")
        .csv(f"{output_path}/delivery/relatorio_final")
    )
    logger.info("Camada Gold salva (Parquet e CSV).")


def run_pipeline():
    spark = get_spark_session()

    try:
        # 1. Extract
        relational_dfs = extract_relational_data(spark)
        # mongo_df = extract_nosql_data(spark) # Mantido comentado se não for cruzar agora

        # 2. Transform
        df_silver = transform_silver(relational_dfs)

        # Log de qualidade simples
        suspicious_count = df_silver.filter(col("is_suspicious") == True).count()
        logger.info(f"Encontradas {suspicious_count} transações suspeitas (Integridade).")

        # 3. Create Gold
        df_gold = create_gold_layer(df_silver)

        # Mostra prévia
        logger.info("Prévia da Camada Gold:")
        df_gold.show()

        # 4. Load
        load_data(df_silver, df_gold)

    except Exception as e:
        logger.error(f"Falha no pipeline: {e}")
        raise
    finally:
        spark.stop()
        logger.info("Pipeline finalizado.")


if __name__ == "__main__":
    run_pipeline()
