"""
Filename: extraction.py
Created Date: Friday, January 16th 2026, 5:06:59 pm
Author: Axel Patrick Chepanski Gonzaga

Módulo de Extração de Dados para o Pipeline ETL.
Responsável pela extração de dados das fontes (PostgreSQL e MongoDB).
"""

from pyspark.sql import DataFrame, SparkSession

from etl.utils.connections import (
    get_mongo_client,
    get_postgres_connection_params,
)
from etl.utils.logging import get_logger

logger = get_logger(__name__)


def extract_relational_data(spark: SparkSession) -> dict[str, DataFrame]:
    """Extrai tabelas do PostgreSQL (Camada Bronze).

    Args:
        spark: SparkSession ativa.

    Returns:
        Dicionário com DataFrames das tabelas associados, contas, movimentacoes.
    """
    logger.info("Extraindo dados do PostgreSQL...")

    tables = ["associados", "contas", "movimentacoes"]
    dfs = {}
    conn_params = get_postgres_connection_params()

    for table in tables:
        logger.info(f"Lendo tabela: {table}")
        dfs[table] = (
            spark.read.format("jdbc")
            .option("url", conn_params["url"])
            .option("dbtable", table)
            .option("user", conn_params["user"])
            .option("password", conn_params["password"])
            .option("driver", conn_params["driver"])
            .load()
        )
    return dfs


def extract_mongo_records() -> list:
    """Extrai logs de interação do MongoDB como lista de tuplas.

    Lê a collection sicoop_logs.interacoes que contém histórico
    de interações dos associados.

    Returns:
        Lista de tuplas com os dados de interação.
    """
    logger.info("Extraindo dados do MongoDB (interacoes)...")

    # Conectar ao MongoDB usando PyMongo
    # Usa try-finally para fechamento da conexão mesmo em caso de exceção
    # (mais robusto que depender apenas do context manager do MongoClient)
    client = get_mongo_client()
    try:
        db = client["sicoop_logs"]
        collection = db["interacoes"]

        # Ler todos os documentos
        documents = list(collection.find())

        if not documents:
            logger.warning("MongoDB: Nenhum documento encontrado!")
            return []

        # Converter para lista de tuplas
        records = [
            (
                str(doc.get("usuario_cpf", "")),
                str(doc.get("acao", "")),
                str(doc.get("plataforma", "")),
                doc.get("timestamp"),
                str(doc.get("detalhes", {}).get("ip", "")),
                str(doc.get("detalhes", {}).get("session_id", "")),
            )
            for doc in documents
        ]

        logger.info(f"MongoDB: {len(records)} registros extraídos.")
        return records

    finally:
        client.close()
        logger.debug("MongoDB: Conexão fechada.")
