"""
Filename: pipeline.py
Created Date: Friday, January 16th 2026, 5:06:59 pm
Author: Axel Patrick Chepanski Gonzaga

Description: Pipeline ETL usando PySpark.
    - Orquestra extração, transformação e carga de dados.
    - Integra PostgreSQL e MongoDB.
    - Aplica anonimização e Data Quality.
    - Persiste em Delta Lake e CSV.
"""

import argparse

import pandas as pd
from pyspark.sql.functions import col, lit

from etl.jobs.extraction import (
    extract_mongo_records,
    extract_relational_data,
)
from etl.jobs.load import load_data
from etl.jobs.transformation import (
    create_gold_layer,
    create_mongo_gold_pandas,
    transform_silver,
)
from etl.utils.logging import (
    get_logger,
    setup_pipeline_logging,
)
from etl.utils.quality import (
    analyze_pandas_quality,
    log_quality_report,
    save_quality_report,
)
from etl.utils.spark_config import get_spark_session

logger = get_logger(__name__)


def parse_args():
    """Parse argumentos de linha de comando."""
    parser = argparse.ArgumentParser(
        description="Pipeline ETL SiCooperative - Processamento de dados"
    )
    parser.add_argument(
        "--output-path",
        "-o",
        type=str,
        default="data_lake",
        help="Diretório base para o Data Lake (default: data_lake)",
    )
    parser.add_argument(
        "--csv-path",
        "-c",
        type=str,
        default=None,
        help=(
            "Diretório específico para arquivos CSV "
            "(default: <output-path>/delivery)"
        ),
    )
    return parser.parse_args()


def run_pipeline(
    output_path: str = "data_lake", csv_path: str | None = None
) -> None:
    """Executa o pipeline ETL completo.

    Fluxo:
    1. Extrai dados do PostgreSQL (associados, contas, movimentacoes)
    2. Extrai dados do MongoDB (interacoes)
    3. Transforma para camada Silver (anonimização, validação)
    4. Cria camada Gold (agregações analíticas)
    5. Persiste em Delta Lake e CSV

    Args:
        output_path: Diretório base para o Data Lake.
        csv_path: Diretório específico para CSVs (parametrizado pelo usuário).
    """
    # Se csv_path não foi especificado, usa o padrão dentro do output_path
    if csv_path is None:
        csv_path = f"{output_path}/delivery"
    # Configurar logging estruturado com arquivo
    setup_pipeline_logging(output_path=output_path, level="INFO")
    # Atualizar logger após configuração
    global logger
    logger = get_logger(__name__)

    logger.info("=" * 60)
    logger.info("    SICOOP ETL PIPELINE - INICIANDO")
    logger.info("=" * 60)
    logger.info(f"Output Path: {output_path}")
    logger.info(f"CSV Path (parametrizado): {csv_path}")

    spark = get_spark_session()

    try:
        # =================================================================
        # ETAPA 1: EXTRAÇÃO (Bronze)
        # =================================================================
        logger.info("\n>>> ETAPA 1: EXTRAÇÃO <<<")

        # 1.1 Dados Relacionais (PostgreSQL)
        relational_dfs = extract_relational_data(spark)

        # 1.2 Dados Semiestruturados (MongoDB)
        # Extrair como lista de tuplas (evita problemas de serialização)
        mongo_records = extract_mongo_records()

        # =================================================================
        # ETAPA 2: TRANSFORMAÇÃO (Silver)
        # =================================================================
        logger.info("\n>>> ETAPA 2: TRANSFORMAÇÃO <<<")

        # 2.1 Transformar dados relacionais
        df_silver = transform_silver(relational_dfs)

        # 2.2 Validação de integridade - Log de transações suspeitas
        suspicious_count = df_silver.filter(
            col("is_suspicious") == lit(True)
        ).count()
        total_count = df_silver.count()
        suspicious_pct = (
            (suspicious_count / total_count * 100) if total_count > 0 else 0
        )
        logger.info(
            f"Transações suspeitas: {suspicious_count}/{total_count} "
            f"({suspicious_pct:.2f}%)"
        )

        # 2.3 Transformar dados do MongoDB (usando Pandas)
        # Pulamos a transformação Spark para MongoDB devido a problemas de
        # serialização no Windows. Os dados serão processados com Pandas.

        # =================================================================
        # ETAPA 2.5: ANÁLISE DE QUALIDADE
        # =================================================================
        logger.info("\n>>> ETAPA 2.5: ANÁLISE DE QUALIDADE <<<")

        quality_metrics = []

        # Qualidade dos dados do PostgreSQL (via Pandas para evitar crash)
        for table_name, df in relational_dfs.items():
            # Converter para Pandas para análise (evita serialização)
            rows = [row.asDict() for row in df.take(df.count())]
            pdf = pd.DataFrame(rows)
            metrics = analyze_pandas_quality(pdf, f"bronze/{table_name}")
            log_quality_report(metrics)
            quality_metrics.append(metrics)

        # Qualidade dos dados do MongoDB
        if mongo_records:
            pdf_mongo = pd.DataFrame(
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
            metrics_mongo = analyze_pandas_quality(
                pdf_mongo, "bronze/interacoes", key_columns=["session_id"]
            )
            log_quality_report(metrics_mongo)
            quality_metrics.append(metrics_mongo)

        # Salvar relatório de qualidade (antes de limpar o data_lake)
        quality_report_path = f"{output_path}/quality/quality_report.csv"

        # =================================================================
        # ETAPA 3: AGREGAÇÃO (Gold)
        # =================================================================
        logger.info("\n>>> ETAPA 3: AGREGAÇÃO <<<")

        # 3.1 Gold - Movimentações
        df_gold = create_gold_layer(df_silver)
        logger.info(
            "Prévia - Agregações de Movimentações (primeiras 20 linhas):"
        )
        for row in df_gold.take(20):
            logger.info(f"  {row}")

        # 3.2 Gold - Interações (usando Pandas)
        pdf_mongo_gold = create_mongo_gold_pandas(mongo_records)
        logger.info("Prévia - Agregações de Interações:")
        logger.info(f"\n{pdf_mongo_gold.to_string(index=False)}")

        # =================================================================
        # ETAPA 4: PERSISTÊNCIA (Load) - Delta Lake
        # =================================================================
        logger.info("\n>>> ETAPA 4: PERSISTÊNCIA (Delta Lake) <<<")

        load_data(
            df_silver=df_silver,
            df_gold=df_gold,
            mongo_records=mongo_records,
            pdf_mongo_gold=pdf_mongo_gold,
            output_path=output_path,
            csv_path=csv_path,  # Diretório parametrizado para CSVs
            use_delta=True,  # Habilita Delta Lake para versionamento
        )

        # Salvar relatório de qualidade (após persistência)
        save_quality_report(quality_metrics, quality_report_path)

        # =================================================================
        # RESUMO FINAL
        # =================================================================
        logger.info("\n" + "=" * 60)
        logger.info("    PIPELINE CONCLUÍDO COM SUCESSO!")
        logger.info("=" * 60)
        logger.info(f"Dados salvos em: {output_path}/")
        logger.info("  - silver/movimentacoes (Delta Lake)")
        logger.info("  - silver/interacoes (Parquet)")
        logger.info("  - gold/analitico_transacoes (Delta Lake)")
        logger.info("  - gold/analitico_interacoes (Parquet)")
        logger.info(f"CSVs salvos em: {csv_path}/")
        logger.info("  - relatorio_transacoes (CSV)")
        logger.info("  - relatorio_interacoes (CSV)")
        logger.info("")
        logger.info("Delta Lake habilitado para versionamento de dados!")

    except Exception as e:
        logger.error(f"Falha no pipeline: {e}")
        raise
    finally:
        spark.stop()
        logger.info("Spark Session encerrada.")


if __name__ == "__main__":
    args = parse_args()
    run_pipeline(output_path=args.output_path, csv_path=args.csv_path)
