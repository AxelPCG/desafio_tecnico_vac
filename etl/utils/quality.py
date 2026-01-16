"""
Filename: quality.py
Author: Axel Patrick Chepanski Gonzaga

Módulo de Data Quality para o pipeline ETL.
Implementa métricas de qualidade de dados conforme requisitos do desafio:
- Percentual de valores nulos por coluna
- Percentual de registros duplicados
- Validações de integridade
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING

import pandas as pd

from etl.utils.logging import get_logger

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

logger = get_logger(__name__)


@dataclass
class QualityMetrics:
    """Métricas de qualidade de um DataFrame."""

    table_name: str
    total_rows: int
    null_percentages: dict[str, float]
    duplicate_percentage: float
    timestamp: str

    def to_dict(self) -> dict:
        """Converte para dicionário."""
        return {
            "table_name": self.table_name,
            "total_rows": self.total_rows,
            "null_percentages": self.null_percentages,
            "duplicate_percentage": self.duplicate_percentage,
            "timestamp": self.timestamp,
        }


def calculate_null_percentages(df: DataFrame) -> dict[str, float]:
    """Calcula o percentual de nulos por coluna.

    Args:
        df: DataFrame Spark.

    Returns:
        Dicionário com coluna -> percentual de nulos.
    """
    total_rows = df.count()
    if total_rows == 0:
        return dict.fromkeys(df.columns, 0.0)

    null_counts = {}
    for column in df.columns:
        null_count = df.filter(df[column].isNull()).count()
        null_counts[column] = round((null_count / total_rows) * 100, 2)

    return null_counts


def calculate_duplicate_percentage(
    df: DataFrame, key_columns: list[str] | None = None
) -> float:
    """Calcula o percentual de registros duplicados.

    Args:
        df: DataFrame Spark.
        key_columns: Colunas para identificar duplicatas. Se None, usa todas.

    Returns:
        Percentual de duplicatas.
    """
    total_rows = df.count()
    if total_rows == 0:
        return 0.0

    if key_columns:
        distinct_rows = df.select(key_columns).distinct().count()
    else:
        distinct_rows = df.distinct().count()

    duplicates = total_rows - distinct_rows
    return round((duplicates / total_rows) * 100, 2)


def analyze_quality(
    df: DataFrame, table_name: str, key_columns: list[str] | None = None
) -> QualityMetrics:
    """Analisa a qualidade de um DataFrame.

    Args:
        df: DataFrame Spark.
        table_name: Nome da tabela/dataset.
        key_columns: Colunas para identificar duplicatas.

    Returns:
        Objeto QualityMetrics com as métricas.
    """
    logger.info(f"Analisando qualidade de: {table_name}")

    total_rows = df.count()
    null_pcts = calculate_null_percentages(df)
    dup_pct = calculate_duplicate_percentage(df, key_columns)

    metrics = QualityMetrics(
        table_name=table_name,
        total_rows=total_rows,
        null_percentages=null_pcts,
        duplicate_percentage=dup_pct,
        timestamp=datetime.now().isoformat(),
    )

    return metrics


def log_quality_report(metrics: QualityMetrics) -> None:
    """Loga um relatório de qualidade formatado.

    Args:
        metrics: Métricas de qualidade.
    """
    logger.info("=" * 60)
    logger.info(f"RELATÓRIO DE QUALIDADE: {metrics.table_name}")
    logger.info("=" * 60)
    logger.info(f"Total de registros: {metrics.total_rows}")
    logger.info(f"Duplicatas: {metrics.duplicate_percentage}%")
    logger.info("Nulos por coluna:")
    for col, pct in metrics.null_percentages.items():
        status = "[WARN]" if pct > 5 else "[OK]"
        logger.info(f"  {status} {col}: {pct}%")
    logger.info("=" * 60)


def save_quality_report(
    metrics_list: list[QualityMetrics], output_path: str
) -> None:
    """Salva relatório de qualidade em CSV.

    Args:
        metrics_list: Lista de métricas de qualidade.
        output_path: Caminho para salvar o arquivo.
    """
    import os

    records = []
    for m in metrics_list:
        for col, pct in m.null_percentages.items():
            records.append(
                {
                    "table_name": m.table_name,
                    "metric_type": "null_percentage",
                    "column": col,
                    "value": pct,
                    "timestamp": m.timestamp,
                }
            )
        records.append(
            {
                "table_name": m.table_name,
                "metric_type": "duplicate_percentage",
                "column": "ALL",
                "value": m.duplicate_percentage,
                "timestamp": m.timestamp,
            }
        )
        records.append(
            {
                "table_name": m.table_name,
                "metric_type": "total_rows",
                "column": "ALL",
                "value": m.total_rows,
                "timestamp": m.timestamp,
            }
        )

    df_report = pd.DataFrame(records)

    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    df_report.to_csv(output_path, index=False)
    logger.info(f"Relatório de qualidade salvo em: {output_path}")


def analyze_pandas_quality(
    df: pd.DataFrame, table_name: str, key_columns: list[str] | None = None
) -> QualityMetrics:
    """Analisa a qualidade de um DataFrame Pandas.

    Args:
        df: DataFrame Pandas.
        table_name: Nome da tabela/dataset.
        key_columns: Colunas para identificar duplicatas.

    Returns:
        Objeto QualityMetrics com as métricas.
    """
    logger.info(f"Analisando qualidade de: {table_name}")

    total_rows = len(df)

    # Percentual de nulos
    null_pcts = {}
    for col in df.columns:
        null_count = df[col].isna().sum()
        null_pcts[col] = (
            round((null_count / total_rows) * 100, 2) if total_rows > 0 else 0.0
        )

    # Percentual de duplicatas
    if key_columns:
        distinct_rows = df[key_columns].drop_duplicates().shape[0]
    else:
        distinct_rows = df.drop_duplicates().shape[0]

    duplicates = total_rows - distinct_rows
    dup_pct = (
        round((duplicates / total_rows) * 100, 2) if total_rows > 0 else 0.0
    )

    metrics = QualityMetrics(
        table_name=table_name,
        total_rows=total_rows,
        null_percentages=null_pcts,
        duplicate_percentage=dup_pct,
        timestamp=datetime.now().isoformat(),
    )

    return metrics
