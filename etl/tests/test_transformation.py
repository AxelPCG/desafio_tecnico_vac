"""
Filename: test_transformation.py
Created Date: Friday, January 16th 2026, 5:06:59 pm
Author: Axel Patrick Chepanski Gonzaga

Testes unitários para funções de transformação.
Testa transformações de dados, agregações e lógica de negócio.
"""

from datetime import date
import sys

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

# Marcar testes Spark como skip no Windows devido a problemas de serialização
skip_on_windows = pytest.mark.skipif(
    sys.platform.startswith("win"),
    reason="PySpark serialization issues on Windows",
)

from etl.jobs.transformation import (  # noqa: E402
    _is_suspicious_transaction,
    create_gold_layer,
    create_mongo_gold_pandas,
    transform_mongo_silver_pandas,
    transform_silver,
)
from etl.utils.spark_config import setup_windows_environment  # noqa: E402


@pytest.fixture(scope="session")
def spark():
    """Cria uma sessão Spark leve para testes."""
    import os
    import shutil

    # Configurar ambiente Windows antes de criar SparkSession
    setup_windows_environment()

    # Verificar se Java está disponível após setup
    if "JAVA_HOME" not in os.environ and not shutil.which("java"):
        pytest.skip(
            "Java não encontrado. Instale JDK 11 ou 17 e configure JAVA_HOME "
            "ou adicione Java ao PATH para executar testes que usam Spark."
        )

    return (
        SparkSession.builder.master("local[1]")
        .appName("TestTransformation")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .getOrCreate()
    )


class TestTransformSilver:
    """Testes para transform_silver()."""

    @skip_on_windows
    def test_transform_silver_joins_correctly(self, spark):
        """Testa se os joins entre tabelas estão corretos."""
        # Dados de teste
        schema_assoc = StructType(
            [
                StructField("id", IntegerType(), True),
                StructField("nome", StringType(), True),
                StructField("sobrenome", StringType(), True),
                StructField("cpf", StringType(), True),
            ]
        )
        df_assoc = spark.createDataFrame(
            [(1, "Joao", "Silva", "111.111.111-11")], schema_assoc
        )

        schema_contas = StructType(
            [
                StructField("id", IntegerType(), True),
                StructField("id_associado", IntegerType(), True),
                StructField("tipo_conta", StringType(), True),
                StructField("agencia", StringType(), True),
                StructField("numero_conta", StringType(), True),
            ]
        )
        df_contas = spark.createDataFrame(
            [(10, 1, "Corrente", "0001", "12345-6")], schema_contas
        )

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
        df_movs = spark.createDataFrame(
            [(100, 10, "Credito", 500.0, date(2024, 1, 1), "Deposito")],
            schema_movs,
        )

        dfs_input = {
            "associados": df_assoc,
            "contas": df_contas,
            "movimentacoes": df_movs,
        }

        # Executar
        df_result = transform_silver(dfs_input)

        # Verificar que o join funcionou usando take() para evitar
        # problemas de serialização
        rows = df_result.take(10)
        assert len(rows) == 1, "Join deve retornar 1 linha"

        # Verificar que os dados estão corretos
        row = rows[0]
        assert row["movimentacao_id"] == 100, "ID de movimentação incorreto"
        assert row["associado_id"] == 1, "ID de associado incorreto"
        assert row["tipo_conta"] == "Corrente", "Tipo de conta incorreto"

    @skip_on_windows
    def test_transform_silver_anonymization(self, spark):
        """Testa se a anonimização está sendo aplicada."""
        schema_assoc = StructType(
            [
                StructField("id", IntegerType(), True),
                StructField("nome", StringType(), True),
                StructField("sobrenome", StringType(), True),
                StructField("cpf", StringType(), True),
            ]
        )
        df_assoc = spark.createDataFrame(
            [(1, "Joao", "Silva", "111.111.111-11")], schema_assoc
        )

        schema_contas = StructType(
            [
                StructField("id", IntegerType(), True),
                StructField("id_associado", IntegerType(), True),
                StructField("tipo_conta", StringType(), True),
                StructField("agencia", StringType(), True),
                StructField("numero_conta", StringType(), True),
            ]
        )
        df_contas = spark.createDataFrame(
            [(10, 1, "Corrente", "0001", "12345-6")], schema_contas
        )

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
        df_movs = spark.createDataFrame(
            [(100, 10, "Credito", 500.0, date(2024, 1, 1), "Deposito")],
            schema_movs,
        )

        dfs_input = {
            "associados": df_assoc,
            "contas": df_contas,
            "movimentacoes": df_movs,
        }

        df_result = transform_silver(dfs_input)
        rows = df_result.take(1)
        assert len(rows) > 0, "Deveria ter pelo menos uma linha"
        row = rows[0]

        # Verificar que cpf_hash existe e é diferente do CPF original
        assert "cpf_hash" in df_result.columns, "Deveria ter coluna cpf_hash"
        assert row["cpf_hash"] != "111.111.111-11", (
            "CPF hash deve ser diferente do original"
        )
        assert len(row["cpf_hash"]) == 64, "Hash SHA-256 deve ter 64 caracteres"

        # Verificar que nome_hash existe
        assert "nome_hash" in df_result.columns, "Deveria ter coluna nome_hash"
        assert len(row["nome_hash"]) == 64, (
            "Hash SHA-256 deve ter 64 caracteres"
        )

    @skip_on_windows
    def test_transform_silver_suspicious_detection(self, spark):
        """Testa detecção de transações suspeitas."""
        schema_assoc = StructType(
            [
                StructField("id", IntegerType(), True),
                StructField("nome", StringType(), True),
                StructField("sobrenome", StringType(), True),
                StructField("cpf", StringType(), True),
            ]
        )
        df_assoc = spark.createDataFrame(
            [(1, "Joao", "Silva", "111.111.111-11")], schema_assoc
        )

        schema_contas = StructType(
            [
                StructField("id", IntegerType(), True),
                StructField("id_associado", IntegerType(), True),
                StructField("tipo_conta", StringType(), True),
                StructField("agencia", StringType(), True),
                StructField("numero_conta", StringType(), True),
            ]
        )
        df_contas = spark.createDataFrame(
            [(10, 1, "Corrente", "0001", "12345-6")], schema_contas
        )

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

        # Transação suspeita: Crédito negativo
        df_movs_suspicious = spark.createDataFrame(
            [(100, 10, "Credito", -100.0, date(2024, 1, 1), "Erro")],
            schema_movs,
        )

        # Transação normal: Crédito positivo
        df_movs_normal = spark.createDataFrame(
            [(101, 10, "Credito", 500.0, date(2024, 1, 1), "Deposito")],
            schema_movs,
        )

        dfs_suspicious = {
            "associados": df_assoc,
            "contas": df_contas,
            "movimentacoes": df_movs_suspicious,
        }

        dfs_normal = {
            "associados": df_assoc,
            "contas": df_contas,
            "movimentacoes": df_movs_normal,
        }

        # Testar transação suspeita
        df_result_suspicious = transform_silver(dfs_suspicious)
        rows_suspicious = df_result_suspicious.take(1)
        assert len(rows_suspicious) > 0, "Deveria ter pelo menos uma linha"
        row_suspicious = rows_suspicious[0]
        assert row_suspicious["is_suspicious"] is True, (
            "Crédito negativo deveria ser suspeito"
        )

        # Testar transação normal
        df_result_normal = transform_silver(dfs_normal)
        rows_normal = df_result_normal.take(1)
        assert len(rows_normal) > 0, "Deveria ter pelo menos uma linha"
        row_normal = rows_normal[0]
        assert row_normal["is_suspicious"] is False, (
            "Crédito positivo não deveria ser suspeito"
        )


class TestCreateGoldLayer:
    """Testes para create_gold_layer()."""

    @skip_on_windows
    def test_create_gold_layer_filters_suspicious(self, spark):
        """Testa se transações suspeitas são filtradas."""
        schema_silver = StructType(
            [
                StructField("movimentacao_id", IntegerType(), True),
                StructField("tipo_conta", StringType(), True),
                StructField("tipo_movimento", StringType(), True),
                StructField("valor", DoubleType(), True),
                StructField("is_suspicious", StringType(), True),
            ]
        )

        # Mistura de transações suspeitas e normais
        data = [
            (1, "Corrente", "Credito", 100.0, "false"),  # Normal
            (2, "Corrente", "Credito", -50.0, "true"),  # Suspeita
            (3, "Poupanca", "Debito", -200.0, "false"),  # Normal
            (4, "Corrente", "Credito", 300.0, "false"),  # Normal
        ]

        df_silver = spark.createDataFrame(data, schema_silver)

        # Executar
        df_gold = create_gold_layer(df_silver)

        # Verificar que apenas transações não suspeitas foram agregadas
        # Deve ter 3 transações normais (1, 3, 4)
        # Usar take() para evitar problemas de serialização
        rows = df_gold.take(10)
        total_transactions = sum(row["qtd_transacoes"] for row in rows)
        assert total_transactions == 3, (
            "Deveria agregar apenas transações não suspeitas"
        )

    @skip_on_windows
    def test_create_gold_layer_aggregations(self, spark):
        """Testa se as agregações estão corretas."""
        schema_silver = StructType(
            [
                StructField("movimentacao_id", IntegerType(), True),
                StructField("tipo_conta", StringType(), True),
                StructField("tipo_movimento", StringType(), True),
                StructField("valor", DoubleType(), True),
                StructField("is_suspicious", StringType(), True),
            ]
        )

        # 3 transações de Crédito em Corrente: 100, 200, 300
        data = [
            (1, "Corrente", "Credito", 100.0, "false"),
            (2, "Corrente", "Credito", 200.0, "false"),
            (3, "Corrente", "Credito", 300.0, "false"),
        ]

        df_silver = spark.createDataFrame(data, schema_silver)
        df_gold = create_gold_layer(df_silver)

        # Verificar agregação usando take() para evitar
        # problemas de serialização
        rows = df_gold.filter(
            (df_gold["tipo_conta"] == "Corrente")
            & (df_gold["tipo_movimento"] == "Credito")
        ).take(1)

        assert len(rows) > 0, "Deveria ter pelo menos uma linha"
        row = rows[0]

        assert row["valor_total"] == 600.0, "Soma deve ser 600"
        assert row["valor_medio"] == 200.0, "Média deve ser 200"
        assert row["qtd_transacoes"] == 3, "Quantidade deve ser 3"


class TestSuspiciousTransactionsLogic:
    """Testes unitários para lógica de detecção de transações suspeitas."""

    def test_credito_negativo_is_suspicious(self):
        """Crédito com valor negativo deve ser suspeito."""
        assert _is_suspicious_transaction("Credito", -100.0) is True

    def test_credito_positivo_is_not_suspicious(self):
        """Crédito com valor positivo não é suspeito."""
        assert _is_suspicious_transaction("Credito", 100.0) is False

    def test_debito_positivo_is_suspicious(self):
        """Débito com valor positivo deve ser suspeito."""
        # Débito deveria ser negativo (saída de dinheiro)
        assert _is_suspicious_transaction("Debito", 100.0) is True

    def test_debito_negativo_is_not_suspicious(self):
        """Débito com valor negativo não é suspeito."""
        assert _is_suspicious_transaction("Debito", -100.0) is False

    def test_pix_recebido_negativo_is_suspicious(self):
        """PIX_Recebido com valor negativo deve ser suspeito."""
        assert _is_suspicious_transaction("PIX_Recebido", -50.0) is True

    def test_pix_recebido_positivo_is_not_suspicious(self):
        """PIX_Recebido com valor positivo não é suspeito."""
        assert _is_suspicious_transaction("PIX_Recebido", 50.0) is False

    def test_pix_enviado_positivo_is_suspicious(self):
        """PIX_Enviado com valor positivo deve ser suspeito."""
        assert _is_suspicious_transaction("PIX_Enviado", 50.0) is True

    def test_pix_enviado_negativo_is_not_suspicious(self):
        """PIX_Enviado com valor negativo não é suspeito."""
        assert _is_suspicious_transaction("PIX_Enviado", -50.0) is False

    def test_boleto_positivo_is_suspicious(self):
        """Boleto com valor positivo deve ser suspeito."""
        assert _is_suspicious_transaction("Boleto", 200.0) is True

    def test_boleto_negativo_is_not_suspicious(self):
        """Boleto com valor negativo não é suspeito."""
        assert _is_suspicious_transaction("Boleto", -200.0) is False

    def test_unknown_type_is_not_suspicious(self):
        """Tipo desconhecido não é suspeito."""
        assert _is_suspicious_transaction("Outro", 100.0) is False
        assert _is_suspicious_transaction("Outro", -100.0) is False


class TestMongoTransformations:
    """Testes para transformações MongoDB usando Pandas."""

    def test_transform_mongo_silver_pandas(self):
        """Testa transformação MongoDB para Silver."""
        mongo_records = [
            (
                "111.111.111-11",
                "login",
                "Android",
                None,
                "192.168.1.1",
                "sess1",
            ),
            (
                "222.222.222-22",
                "logout",
                "iOS",
                None,
                "192.168.1.2",
                "sess2",
            ),
        ]

        pdf_silver = transform_mongo_silver_pandas(mongo_records)

        # Verificar estrutura
        assert isinstance(pdf_silver, pd.DataFrame), (
            "Deveria retornar DataFrame Pandas"
        )
        assert "cpf_hash" in pdf_silver.columns, "Deveria ter coluna cpf_hash"
        assert "usuario_cpf" not in pdf_silver.columns, (
            "CPF original deve ser removido"
        )
        assert len(pdf_silver) == 2, "Deveria ter 2 registros"

        # Verificar anonimização
        assert len(pdf_silver["cpf_hash"].iloc[0]) == 64, (
            "Hash deve ter 64 caracteres"
        )

    def test_create_mongo_gold_pandas_aggregation(self):
        """Testa agregação MongoDB Gold."""
        mongo_records = [
            (
                "111.111.111-11",
                "login",
                "Android",
                None,
                "192.168.1.1",
                "sess1",
            ),
            (
                "111.111.111-11",
                "login",
                "Android",
                None,
                "192.168.1.1",
                "sess2",
            ),
            ("222.222.222-22", "login", "iOS", None, "192.168.1.2", "sess3"),
            (
                "111.111.111-11",
                "logout",
                "Android",
                None,
                "192.168.1.1",
                "sess1",
            ),
        ]

        pdf_gold = create_mongo_gold_pandas(mongo_records)

        # Verificar estrutura
        assert isinstance(pdf_gold, pd.DataFrame), (
            "Deveria retornar DataFrame Pandas"
        )
        assert "acao" in pdf_gold.columns, "Deveria ter coluna acao"
        assert "plataforma" in pdf_gold.columns, "Deveria ter coluna plataforma"
        assert "total_acoes" in pdf_gold.columns, (
            "Deveria ter coluna total_acoes"
        )
        assert "usuarios_unicos" in pdf_gold.columns, (
            "Deveria ter coluna usuarios_unicos"
        )

        # Verificar agregação login/Android
        login_android = pdf_gold[
            (pdf_gold["acao"] == "login")
            & (pdf_gold["plataforma"] == "Android")
        ]
        assert len(login_android) == 1, (
            "Deveria ter uma linha para login/Android"
        )
        assert login_android["total_acoes"].values[0] == 2, (
            "Deveria ter 2 logins no Android"
        )
        assert login_android["usuarios_unicos"].values[0] == 1, (
            "Deveria ter 1 usuário único (mesmo CPF)"
        )

    def test_create_mongo_gold_pandas_empty_input(self):
        """Testa comportamento com lista vazia."""
        pdf_gold = create_mongo_gold_pandas([])

        # Deve retornar DataFrame vazio mas com colunas corretas
        assert isinstance(pdf_gold, pd.DataFrame), (
            "Deveria retornar DataFrame Pandas"
        )
        assert len(pdf_gold) == 0, "Deveria estar vazio"
        assert "acao" in pdf_gold.columns, "Deveria ter coluna acao"
