"""
Filename: __init__.py
Author: Axel Patrick Chepanski Gonzaga

Description:
Utilitários para o pipeline ETL.
"""

from etl.utils.connections import (
    get_mongo_client,
    get_mongo_uri,
    get_postgres_connection_params,
    get_spark_jdbc_url,
)
from etl.utils.logging import (
    get_logger,
    setup_data_generator_logging,
    setup_logging,
    setup_pipeline_logging,
)
from etl.utils.quality import (
    QualityMetrics,
    analyze_pandas_quality,
    analyze_quality,
    log_quality_report,
    save_quality_report,
)
from etl.utils.spark_config import get_spark_session, setup_windows_environment

__all__ = [
    # Connections
    "get_mongo_client",
    "get_mongo_uri",
    "get_postgres_connection_params",
    "get_spark_jdbc_url",
    # Logging
    "get_logger",
    "setup_logging",
    "setup_pipeline_logging",
    "setup_data_generator_logging",
    # Quality
    "QualityMetrics",
    "analyze_quality",
    "analyze_pandas_quality",
    "log_quality_report",
    "save_quality_report",
    # Spark Config
    "get_spark_session",
    "setup_windows_environment",
]
