"""
Módulo de Persistência de Dados para o Pipeline ETL.

Responsável pela escrita dos dados transformados em disco.

Autor: Axel Patrick Chepanski Gonzaga
"""

import os
import shutil
from typing import Optional

import pandas as pd
from pyspark.sql import DataFrame

from etl.jobs.transformation import transform_mongo_silver_pandas
from etl.utils.logging import get_logger

logger = get_logger(__name__)


def load_data(
    df_silver: DataFrame,
    df_gold: DataFrame,
    mongo_records: Optional[list] = None,
    pdf_mongo_gold: Optional[pd.DataFrame] = None,
    output_path: str = "data_lake",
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
        use_delta: Se True, usa Delta Lake. Se False, usa Parquet simples.
    """
    logger.info(f"Escrevendo dados em: {output_path}")
    format_type = "delta" if use_delta else "parquet"
    logger.info(f"Formato de armazenamento: {format_type.upper()}")

    # Tratamento de caminho para garantir compatibilidade
    if os.path.exists(output_path):
        try:
            shutil.rmtree(output_path)
        except OSError as e:
            logger.warning(
                f"Não foi possível limpar diretório {output_path}: {e}"
            )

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

    # 3. CSV para área de negócio (diretório parametrizado)
    (
        df_gold.coalesce(1)
        .write.mode("overwrite")
        .option("header", "true")
        .csv(f"{output_path}/delivery/relatorio_transacoes")
    )
    logger.info("Delivery/relatorio_transacoes salvo (CSV).")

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

        # 6. CSV de interações para área de negócio
        delivery_path = f"{output_path}/delivery/relatorio_interacoes"
        os.makedirs(delivery_path, exist_ok=True)
        pdf_mongo_gold.to_csv(f"{delivery_path}/interacoes.csv", index=False)
        logger.info("Delivery/relatorio_interacoes salvo (CSV via Pandas).")

    logger.info(
        "=== Todas as camadas do Data Lake foram salvas com sucesso! ==="
    )
