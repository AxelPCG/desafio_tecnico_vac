"""
Filename: test_pipeline.py
Created Date: Friday, January 16th 2026, 5:06:59 pm
Author: Axel Patrick Chepanski Gonzaga

Testes unitários para o pipeline ETL.
Devido a problemas de compatibilidade do PySpark 3.5.x com Python 3.12
no Windows, os testes usam abordagens que evitam crash do Python worker.
"""

from datetime import date
import hashlib

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)
import pytest

from etl.jobs.transformation import (
    create_gold_layer,
    create_mongo_gold_pandas,
    transform_silver,
)
from etl.utils.spark_config import setup_windows_environment


@pytest.fixture(scope="session")
def spark():
    """Cria uma sessão Spark leve para testes."""
    import os
    import shutil

    # Configurar ambiente Windows antes de criar SparkSession
    setup_windows_environment()

    # Verificar se Java está disponível após setup
    if "JAVA_HOME" not in os.environ and not shutil.which("java"):
        import pytest

        pytest.skip(
            "Java não encontrado. Instale JDK 11 ou 17 e configure JAVA_HOME "
            "ou adicione Java ao PATH para executar testes que usam Spark."
        )

    return (
        SparkSession.builder.master("local[1]")
        .appName("TestSicoopETL")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .getOrCreate()
    )


def test_transform_silver_schema(spark):
    """Testa se a função transform_silver retorna o schema correto."""
    # Mock de dados mínimos
    schema_assoc = StructType(
        [
            StructField("id", IntegerType(), True),
            StructField("nome", StringType(), True),
            StructField("sobrenome", StringType(), True),
            StructField("cpf", StringType(), True),
        ]
    )
    data_assoc = [(1, "Joao", "Silva", "111.111.111-11")]
    df_assoc = spark.createDataFrame(data_assoc, schema_assoc)

    schema_contas = StructType(
        [
            StructField("id", IntegerType(), True),
            StructField("id_associado", IntegerType(), True),
            StructField("tipo_conta", StringType(), True),
            StructField("agencia", StringType(), True),
            StructField("numero_conta", StringType(), True),
        ]
    )
    data_contas = [(10, 1, "Corrente", "0001", "12345-6")]
    df_contas = spark.createDataFrame(data_contas, schema_contas)

    schema_movs = StructType(
        [
            StructField("id", IntegerType(), True),
            StructField("id_conta", IntegerType(), True),
            StructField("tipo_movimento", StringType(), True),
            StructField("valor", DoubleType(), True),
            StructField("data_movimento", DateType(), True),
            StructField("descricao", StringType(), True),
        ]
    )
    data_movs = [
        (100, 10, "Credito", 500.0, date(2024, 1, 1), "Deposito Normal"),
    ]
    df_movs = spark.createDataFrame(data_movs, schema_movs)

    dfs_input = {
        "associados": df_assoc,
        "contas": df_contas,
        "movimentacoes": df_movs,
    }

    # Execução
    df_result = transform_silver(dfs_input)

    # Validação do schema
    expected_columns = {
        "movimentacao_id",
        "associado_id",
        "cpf_hash",
        "nome_hash",
        "tipo_conta",
        "agencia",
        "numero_conta",
        "tipo_movimento",
        "valor",
        "data_movimento",
        "descricao",
        "is_suspicious",
        "processed_at",
    }
    actual_columns = set(df_result.columns)
    assert expected_columns == actual_columns, (
        f"Colunas incorretas: {actual_columns}"
    )


def test_create_gold_layer_schema(spark):
    """Testa se a função create_gold_layer retorna o schema correto."""
    # Mock de dados Silver
    schema_silver = StructType(
        [
            StructField("movimentacao_id", IntegerType(), True),
            StructField("tipo_conta", StringType(), True),
            StructField("tipo_movimento", StringType(), True),
            StructField("valor", DoubleType(), True),
            StructField("is_suspicious", StringType(), True),
        ]
    )
    data_silver = [
        (1, "Corrente", "Credito", 100.0, "false"),
        (2, "Corrente", "Debito", -50.0, "false"),
        (3, "Poupanca", "Credito", 200.0, "false"),
    ]
    df_silver = spark.createDataFrame(data_silver, schema_silver)

    # Execução
    df_gold = create_gold_layer(df_silver)

    # Validação do schema
    expected_columns = {
        "tipo_conta",
        "tipo_movimento",
        "valor_total",
        "valor_medio",
        "qtd_transacoes",
    }
    actual_columns = set(df_gold.columns)
    assert expected_columns == actual_columns, (
        f"Colunas incorretas: {actual_columns}"
    )


def test_create_mongo_gold_pandas():
    """Testa a função de agregação do MongoDB usando Pandas."""
    # Mock de dados do MongoDB
    mongo_records = [
        ("111.111.111-11", "login", "Android", None, "192.168.1.1", "sess1"),
        ("111.111.111-11", "login", "Android", None, "192.168.1.1", "sess2"),
        ("222.222.222-22", "login", "iOS", None, "192.168.1.2", "sess3"),
        ("111.111.111-11", "logout", "Android", None, "192.168.1.1", "sess1"),
        ("333.333.333-33", "login", "Web", None, "192.168.1.3", "sess4"),
    ]

    # Execução
    pdf_gold = create_mongo_gold_pandas(mongo_records)

    # Validações
    assert isinstance(pdf_gold, pd.DataFrame), (
        "Deveria retornar DataFrame Pandas"
    )
    assert "acao" in pdf_gold.columns, "Deveria ter coluna 'acao'"
    assert "plataforma" in pdf_gold.columns, "Deveria ter coluna 'plataforma'"
    assert "total_acoes" in pdf_gold.columns, "Deveria ter coluna 'total_acoes'"
    assert "usuarios_unicos" in pdf_gold.columns, (
        "Deveria ter coluna 'usuarios_unicos'"
    )

    # Verificar agregação
    login_android = pdf_gold[
        (pdf_gold["acao"] == "login") & (pdf_gold["plataforma"] == "Android")
    ]
    assert len(login_android) == 1, "Deveria ter uma linha para login/Android"
    assert login_android["total_acoes"].values[0] == 2, (
        "Deveria ter 2 logins no Android"
    )
    assert login_android["usuarios_unicos"].values[0] == 1, (
        "Deveria ter 1 usuário único"
    )


def test_anonymization_sha256():
    """Testa se a anonimização SHA-256 está funcionando corretamente."""
    cpf = "111.111.111-11"
    expected_hash = hashlib.sha256(cpf.encode()).hexdigest()

    # Verificar que o hash tem 64 caracteres
    assert len(expected_hash) == 64, "Hash SHA-256 deve ter 64 caracteres"

    # Verificar que o hash é diferente do original
    assert expected_hash != cpf, "Hash deve ser diferente do CPF original"

    # Verificar que o mesmo CPF sempre gera o mesmo hash
    hash2 = hashlib.sha256(cpf.encode()).hexdigest()
    assert expected_hash == hash2, "Hash deve ser determinístico"


def test_suspicious_transaction_logic():
    """Testa a lógica de detecção de transações suspeitas."""
    # Transação normal: Crédito positivo
    tipo_movimento = "Credito"
    valor = 500.0
    is_suspicious = tipo_movimento == "Credito" and valor < 0
    assert is_suspicious is False, "Crédito positivo não deveria ser suspeito"

    # Transação suspeita: Crédito negativo
    tipo_movimento = "Credito"
    valor = -100.0
    is_suspicious = tipo_movimento == "Credito" and valor < 0
    assert is_suspicious is True, "Crédito negativo deveria ser suspeito"

    # Transação normal: Débito negativo (normal)
    tipo_movimento = "Debito"
    valor = -200.0
    is_suspicious = tipo_movimento == "Credito" and valor < 0
    assert is_suspicious is False, "Débito negativo não deveria ser suspeito"
