"""
Filename: load.py
Created Date: Friday, January 16th 2026, 5:06:59 pm
Author: Axel Patrick Chepanski Gonzaga

Módulo de Persistência de Dados para o Pipeline ETL.
Responsável pela escrita dos dados transformados em disco.
"""

import os
import shutil
from typing import Optional

import pandas as pd
from pyspark.sql import DataFrame

from etl.jobs.transformation import transform_mongo_silver_pandas
from etl.utils.logging import get_logger

logger = get_logger(__name__)


def _clean_directory_except_logs(path: str) -> None:
    """Remove conteúdo do diretório, preservando a pasta de logs.

    Args:
        path: Caminho do diretório a ser limpo.
    """
    if not os.path.exists(path):
        return

    for item in os.listdir(path):
        item_path = os.path.join(path, item)
        # Preservar pasta de logs
        if item == "logs":
            continue
        try:
            if os.path.isdir(item_path):
                shutil.rmtree(item_path)
            else:
                os.remove(item_path)
        except OSError as e:
            logger.warning(f"Não foi possível remover {item_path}: {e}")


def load_data(
    df_silver: DataFrame,
    df_gold: DataFrame,
    mongo_records: Optional[list] = None,
    pdf_mongo_gold: Optional[pd.DataFrame] = None,
    output_path: str = "data_lake",
    csv_path: Optional[str] = None,
    use_delta: bool = True,
) -> None:
    """Escreve os dados transformados em disco.

    Persiste dados das camadas Silver e Gold em Delta Lake (com versionamento)
    e gera CSV para entrega à área de negócio.

    Args:
        df_silver: DataFrame Silver de movimentações (Spark).
        df_gold: DataFrame Gold de movimentações agregadas (Spark).
        mongo_records: Lista de tuplas com dados do MongoDB (opcional).
        pdf_mongo_gold: DataFrame Pandas Gold de interações (opcional).
        output_path: Diretório base do Data Lake.
        csv_path: Diretório específico para arquivos CSV (parametrizado).
        use_delta: Se True, usa Delta Lake. Se False, usa Parquet simples.
    """
    # Se csv_path não foi especificado, usa o padrão
    if csv_path is None:
        csv_path = f"{output_path}/delivery"

    logger.info(f"Escrevendo dados em: {output_path}")
    logger.info(f"CSVs serão salvos em: {csv_path}")
    format_type = "delta" if use_delta else "parquet"
    logger.info(f"Formato de armazenamento: {format_type.upper()}")

    # Limpar diretório de saída, preservando logs
    _clean_directory_except_logs(output_path)

    # =========================================================================
    # DADOS RELACIONAIS (PostgreSQL) - Usando Spark + Delta Lake
    # =========================================================================

    # 1. Salvar Silver - Movimentações (Delta Lake particionado)
    (
        df_silver.write.format(format_type)
        .mode("overwrite")
        .partitionBy("tipo_conta")
        .save(f"{output_path}/silver/movimentacoes")
    )
    logger.info(f"Silver/movimentacoes salvo ({format_type}, particionado).")

    # 2. Salvar Gold - Analítico Transações (Delta Lake)
    (
        df_gold.write.format(format_type)
        .mode("overwrite")
        .save(f"{output_path}/gold/analitico_transacoes")
    )
    logger.info(f"Gold/analitico_transacoes salvo ({format_type}).")

    # 3. CSV para área de negócio (diretório parametrizado pelo usuário)
    csv_transacoes_path = f"{csv_path}/relatorio_transacoes"
    (
        df_gold.coalesce(1)
        .write.mode("overwrite")
        .option("header", "true")
        .csv(csv_transacoes_path)
    )
    logger.info(f"Relatório de transações salvo em: {csv_transacoes_path}")

    # =========================================================================
    # DADOS SEMIESTRUTURADOS (MongoDB) - Usando Pandas
    # =========================================================================

    if mongo_records:
        # 4. Salvar Silver - Interações (Parquet via Pandas)
        pdf_silver = transform_mongo_silver_pandas(mongo_records)

        # Criar diretório e salvar
        silver_path = f"{output_path}/silver/interacoes"
        os.makedirs(silver_path, exist_ok=True)
        pdf_silver.to_parquet(f"{silver_path}/interacoes.parquet", index=False)
        logger.info("Silver/interacoes salvo (Parquet via Pandas).")

    if pdf_mongo_gold is not None:
        # 5. Salvar Gold - Analítico Interações (Parquet via Pandas)
        gold_path = f"{output_path}/gold/analitico_interacoes"
        os.makedirs(gold_path, exist_ok=True)
        pdf_mongo_gold.to_parquet(
            f"{gold_path}/interacoes.parquet", index=False
        )
        logger.info("Gold/analitico_interacoes salvo (Parquet via Pandas).")

        # 6. CSV de interações para área de negócio (diretório parametrizado)
        csv_interacoes_path = f"{csv_path}/relatorio_interacoes"
        os.makedirs(csv_interacoes_path, exist_ok=True)
        pdf_mongo_gold.to_csv(
            f"{csv_interacoes_path}/interacoes.csv", index=False
        )
        logger.info(f"Relatório de interações salvo em: {csv_interacoes_path}")

    logger.info(
        "=== Todas as camadas do Data Lake foram salvas com sucesso! ==="
    )
