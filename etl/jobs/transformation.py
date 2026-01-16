"""
Filename: transformation.py
Created Date: Friday, January 16th 2026, 5:06:59 pm
Author: Axel Patrick Chepanski Gonzaga

Módulo de Transformação de Dados para o Pipeline ETL.
Responsável pelas transformações, anonimização e agregações de dados.
"""

import hashlib

import pandas as pd
from pyspark.sql import DataFrame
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

from etl.utils.logging import get_logger

logger = get_logger(__name__)


def _is_suspicious_transaction(tipo_movimento: str, valor: float) -> bool:
    """Verifica se uma transação é suspeita baseado nas regras de negócio.

    Regras:
    - Créditos/PIX_Recebido devem ter valor positivo (entrada)
    - Débitos/PIX_Enviado/Boleto devem ter valor negativo (saída)

    Args:
        tipo_movimento: Tipo da movimentação.
        valor: Valor da transação.

    Returns:
        True se a transação for suspeita.
    """
    # Entradas que deveriam ser positivas
    if tipo_movimento in ["Credito", "PIX_Recebido"] and valor < 0:
        return True
    # Saídas que deveriam ser negativas
    if tipo_movimento in ["Debito", "PIX_Enviado", "Boleto"] and valor > 0:
        return True
    return False


def anonymize_cpf_pandas(cpf: str) -> str:
    """Anonimiza CPF usando SHA-256 (Pandas).

    Args:
        cpf: CPF a ser anonimizado.

    Returns:
        Hash SHA-256 do CPF.
    """
    return hashlib.sha256(str(cpf).encode()).hexdigest()


def transform_silver(dfs: dict[str, DataFrame]) -> DataFrame:
    """Aplica regras de negócio, limpeza e anonimização (Camada Silver).

    Args:
        dfs: Dicionário com DataFrames das tabelas relacionais.

    Returns:
        DataFrame transformado da camada Silver.
    """
    logger.info("Iniciando transformações da Camada Silver...")

    df_assoc = dfs["associados"]
    df_contas = dfs["contas"]
    df_movs = dfs["movimentacoes"]

    # 1. Join das tabelas
    df_joined = (
        df_movs.alias("m")
        .join(df_contas.alias("c"), col("m.id_conta") == col("c.id"), "inner")
        .join(
            df_assoc.alias("a"), col("c.id_associado") == col("a.id"), "inner"
        )
    )

    # 2. Anonimização (LGPD)
    df_silver = df_joined.withColumn(
        "cpf_hash", sha2(col("a.cpf"), 256)
    ).withColumn(
        "nome_hash",
        sha2(concat(col("a.nome"), lit(" "), col("a.sobrenome")), 256),
    )

    # 3. Validação de Integridade (Dados Sujos)
    # Regras de negócio para transações suspeitas:
    # - Crédito/PIX_Recebido com valor negativo (deveria ser positivo)
    # - Débito/PIX_Enviado/Boleto com valor positivo (deveria ser negativo)
    df_silver = df_silver.withColumn(
        "is_suspicious",
        when(
            # Entradas que deveriam ser positivas mas estão negativas
            (col("tipo_movimento").isin(["Credito", "PIX_Recebido"]))
            & (col("valor") < 0),
            lit(True),
        )
        .when(
            # Saídas que deveriam ser negativas mas estão positivas
            (col("tipo_movimento").isin(["Debito", "PIX_Enviado", "Boleto"]))
            & (col("valor") > 0),
            lit(True),
        )
        .otherwise(lit(False)),
    )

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
        current_timestamp().alias("processed_at"),
    )

    return final_df


def create_gold_layer(df_silver: DataFrame) -> DataFrame:
    """Cria agregações para análise de negócio (Camada Gold).

    Filtra transações suspeitas e agrupa por tipo_conta e tipo_movimento.

    Args:
        df_silver: DataFrame da camada Silver com movimentações.

    Returns:
        DataFrame agregado com métricas por tipo de conta e movimento.
    """
    logger.info("Criando agregações da Camada Gold (Movimentações)...")

    df_gold = (
        df_silver.filter(col("is_suspicious") == lit(False))
        .groupBy("tipo_conta", "tipo_movimento")
        .agg(
            _sum("valor").alias("valor_total"),
            avg("valor").alias("valor_medio"),
            count("movimentacao_id").alias("qtd_transacoes"),
        )
        .orderBy("tipo_conta", "tipo_movimento")
    )

    return df_gold


def create_mongo_gold_pandas(mongo_records: list) -> pd.DataFrame:
    """Cria agregações de interações usando Pandas diretamente.

    Agrupa por ação e plataforma para análise de comportamento.
    Evita problemas de serialização do PySpark no Windows.

    Args:
        mongo_records: Lista de tuplas com dados do MongoDB.

    Returns:
        DataFrame Pandas agregado com métricas de interação.
    """
    logger.info("Criando agregações da Camada Gold (Interações) com Pandas...")

    # Criar DataFrame Pandas
    pdf = pd.DataFrame(
        mongo_records,
        columns=[
            "usuario_cpf",
            "acao",
            "plataforma",
            "timestamp",
            "ip",
            "session_id",
        ],
    )

    # Anonimizar CPF
    pdf["cpf_hash"] = pdf["usuario_cpf"].apply(anonymize_cpf_pandas)

    # Agregar
    pdf_gold = (
        pdf.groupby(["acao", "plataforma"])
        .agg(
            total_acoes=("acao", "count"),
            usuarios_unicos=("cpf_hash", "nunique"),
        )
        .reset_index()
        .sort_values("total_acoes", ascending=False)
    )

    return pdf_gold


def transform_mongo_silver_pandas(mongo_records: list) -> pd.DataFrame:
    """Transforma dados do MongoDB para camada Silver usando Pandas.

    Aplica anonimização de CPF e estrutura os dados.

    Args:
        mongo_records: Lista de tuplas com dados do MongoDB.

    Returns:
        DataFrame Pandas da camada Silver.
    """
    pdf_silver = pd.DataFrame(
        mongo_records,
        columns=[
            "usuario_cpf",
            "acao",
            "plataforma",
            "timestamp",
            "ip",
            "session_id",
        ],
    )

    # Anonimizar CPF
    pdf_silver["cpf_hash"] = pdf_silver["usuario_cpf"].apply(
        anonymize_cpf_pandas
    )
    pdf_silver = pdf_silver.drop(columns=["usuario_cpf"])

    return pdf_silver
