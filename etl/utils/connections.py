"""
Filename: connections.py
Author: Axel Patrick Chepanski Gonzaga

Módulo de Conexões para o Pipeline ETL.
Centraliza configurações e conexões com PostgreSQL, MongoDB e Spark.
"""

import os
from typing import Optional

from dotenv import load_dotenv
from pymongo import MongoClient

from etl.utils.logging import get_logger

logger = get_logger(__name__)

# Carrega variáveis de ambiente
load_dotenv()

# Configurações PostgreSQL (Mesmos defaults do generator)
PG_HOST = os.getenv("POSTGRES_HOST", "localhost")
PG_PORT = os.getenv("POSTGRES_PORT", "5433")
PG_DB = os.getenv("POSTGRES_DB", "sicoop_db")
PG_USER = os.getenv("POSTGRES_USER", "admin")
PG_PASS = os.getenv("POSTGRES_PASSWORD", "password123")
PG_URL = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"

# Configurações MongoDB
MONGO_HOST = os.getenv("MONGO_HOST", "localhost")
MONGO_PORT = os.getenv("MONGO_PORT", "27018")
MONGO_USER = os.getenv("MONGO_USER", "admin")
MONGO_PASS = os.getenv("MONGO_PASSWORD", "password123")
MONGO_URI = (
    f"mongodb://{MONGO_USER}:{MONGO_PASS}@{MONGO_HOST}:{MONGO_PORT}/"
    "sicoop_logs.interacoes?authSource=admin"
)


def get_postgres_connection_params() -> dict[str, str]:
    """Retorna parâmetros de conexão PostgreSQL.

    Returns:
        Dicionário com parâmetros de conexão.
    """
    return {
        "url": PG_URL,
        "user": PG_USER,
        "password": PG_PASS,
        "driver": "org.postgresql.Driver",
    }


def get_mongo_uri(database: Optional[str] = None) -> str:
    """Retorna URI de conexão MongoDB.

    Args:
        database: Nome do banco de dados (opcional).

    Returns:
        URI de conexão MongoDB.
    """
    if database:
        return (
            f"mongodb://{MONGO_USER}:{MONGO_PASS}@{MONGO_HOST}:{MONGO_PORT}/"
            f"{database}?authSource=admin"
        )
    return (
        f"mongodb://{MONGO_USER}:{MONGO_PASS}@{MONGO_HOST}:{MONGO_PORT}/"
        "?authSource=admin"
    )


def get_mongo_client() -> MongoClient:
    """Cria e retorna cliente MongoDB.

    Returns:
        Cliente MongoDB configurado.
    """
    uri = get_mongo_uri()
    return MongoClient(uri)


def get_spark_jdbc_url() -> str:
    """Retorna URL JDBC para PostgreSQL.

    Returns:
        URL JDBC formatada.
    """
    return PG_URL
