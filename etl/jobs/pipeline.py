"""
Filename: pipeline.py
Author: Axel Patrick Chepanski Gonzaga
Description: Pipeline ETL Sênior usando PySpark.
    - Extrai dados do Postgres e MongoDB.
    - Transforma (Bronze -> Silver) com anonimização e Data Quality.
    - Carrega (Silver -> Gold) em Parquet e CSV.
"""

import logging
import os
import shutil
import sys
import urllib.request  # Necessário para baixar winutils

# Configuração de Logs
logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)


# --- CORREÇÃO DE AMBIENTE WINDOWS (Sênior Fix) ---
def setup_windows_environment():
    """Configura dependências nativas do Spark/Hadoop no Windows."""
    if not sys.platform.startswith("win"):
        return

    logger.info(
        ">>> Ambiente Windows detectado. Configurando dependências... <<<"
    )

    # 1. Configuração do Python (Evita erro de 'python3 not found')
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    # 2. Auto-detecção do JAVA_HOME
    if "JAVA_HOME" not in os.environ:
        java_path = shutil.which("java")
        if java_path:
            # Ex: .../bin/java.exe -> .../
            java_home = os.path.dirname(os.path.dirname(java_path))
            os.environ["JAVA_HOME"] = java_home
            logger.info(f"JAVA_HOME configurado automaticamente: {java_home}")
        else:
            logger.warning(
                "Java não encontrado no PATH! Instale o JDK 11 ou 17."
            )

    # 3. Solução Definitiva para HADOOP_HOME e winutils.exe
    # O Spark no Windows precisa do winutils.exe e hadoop.dll para IO.
    base_dir = os.getcwd()
    hadoop_home = os.path.join(base_dir, "hadoop_v3")
    hadoop_bin = os.path.join(hadoop_home, "bin")

    # Arquivos necessários
    winutils_path = os.path.join(hadoop_bin, "winutils.exe")
    hadoop_dll_path = os.path.join(hadoop_bin, "hadoop.dll")

    os.makedirs(hadoop_bin, exist_ok=True)

    # Download winutils.exe
    if not os.path.exists(winutils_path):
        logger.info("winutils.exe não encontrado. Baixando automaticamente...")
        try:
            url = "https://github.com/cdarlint/winutils/raw/master/hadoop-3.2.2/bin/winutils.exe"
            urllib.request.urlretrieve(url, winutils_path)
            logger.info("winutils.exe baixado com sucesso.")
        except Exception as e:
            logger.error(f"Falha ao baixar winutils.exe: {e}")

    # Download hadoop.dll (ESSENCIAL PARA O ERRO UnsatisfiedLinkError)
    if not os.path.exists(hadoop_dll_path):
        logger.info("hadoop.dll não encontrado. Baixando automaticamente...")
        try:
            url_dll = "https://github.com/cdarlint/winutils/raw/master/hadoop-3.2.2/bin/hadoop.dll"
            urllib.request.urlretrieve(url_dll, hadoop_dll_path)
            logger.info("hadoop.dll baixado com sucesso.")
        except Exception as e:
            logger.error(f"Falha ao baixar hadoop.dll: {e}")

    # Configura as variáveis de ambiente do Hadoop
    os.environ["HADOOP_HOME"] = hadoop_home

    # Adiciona ao PATH para garantir que o Spark encontre a DLL
    if hadoop_bin not in os.environ["PATH"]:
        logger.info(f"Adicionando {hadoop_bin} ao PATH do processo.")
        os.environ["PATH"] += os.pathsep + hadoop_bin

    logger.info(f"HADOOP_HOME configurado: {hadoop_home}")


# Executa a configuração antes de importar o SparkSession
setup_windows_environment()
# -------------------------------------------------

from dotenv import load_dotenv  # noqa: E402
import pandas as pd  # noqa: E402
from pymongo import MongoClient  # noqa: E402
from pyspark.sql import DataFrame, SparkSession  # noqa: E402
from pyspark.sql.functions import (  # noqa: E402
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

# Import condicional para funcionar como script e como módulo
try:
    from etl.utils.quality import (
        analyze_pandas_quality,
        log_quality_report,
        save_quality_report,
    )
except ModuleNotFoundError:
    from pathlib import Path
    import sys

    # Adicionar o diretório raiz ao path
    root_dir = Path(__file__).parent.parent.parent
    sys.path.insert(0, str(root_dir))
    from etl.utils.quality import (
        analyze_pandas_quality,
        log_quality_report,
        save_quality_report,
    )

# Carrega variáveis de ambiente
load_dotenv()

# Configurações de Banco (Mesmos defaults do generator)
PG_HOST = os.getenv("POSTGRES_HOST", "localhost")
PG_PORT = os.getenv("POSTGRES_PORT", "5433")
PG_DB = os.getenv("POSTGRES_DB", "sicoop_db")
PG_USER = os.getenv("POSTGRES_USER", "admin")
PG_PASS = os.getenv("POSTGRES_PASSWORD", "password123")
PG_URL = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"

# Configuração Mongo
MONGO_HOST = os.getenv("MONGO_HOST", "localhost")
MONGO_PORT = os.getenv("MONGO_PORT", "27018")
MONGO_USER = os.getenv("MONGO_USER", "admin")
MONGO_PASS = os.getenv("MONGO_PASSWORD", "password123")
# Importante: O conector Spark precisa da URI completa
MONGO_URI = (
    f"mongodb://{MONGO_USER}:{MONGO_PASS}@{MONGO_HOST}:{MONGO_PORT}/"
    "sicoop_logs.interacoes?authSource=admin"
)


def get_spark_session(app_name: str = "SicoopETL") -> SparkSession:
    """Inicializa a SparkSession com os drivers necessários."""
    logger.info("Iniciando Spark Session e baixando drivers (pode demorar)...")

    # Pacotes Maven necessários
    # - PostgreSQL driver para JDBC
    # - Delta Lake para versionamento de dados (Bônus)
    packages = [
        "org.postgresql:postgresql:42.6.0",
        "io.delta:delta-spark_2.12:3.1.0",
    ]

    warehouse_dir = os.getcwd().replace(os.sep, "/")

    return (
        SparkSession.builder.appName(app_name)
        .config("spark.jars.packages", ",".join(packages))
        .config("spark.sql.shuffle.partitions", "4")
        # --- DELTA LAKE CONFIGURATION ---
        .config(
            "spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension"
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        # Correção extra para Windows: define diretório warehouse local
        .config(
            "spark.sql.warehouse.dir",
            f"file:///{warehouse_dir}/spark-warehouse",
        )
        # --- FIX DE REDE PARA WINDOWS ---
        # Força o Spark a usar loopback (localhost)
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        # Define portas fixas para evitar bloqueio de Firewall
        .config("spark.blockManager.port", "10025")
        .config("spark.driver.port", "10026")
        # --- FIX PARA PYSPARK NO WINDOWS ---
        # Desabilita Arrow para evitar crashes do Python worker
        .config("spark.sql.execution.arrow.pyspark.enabled", "false")
        .config("spark.sql.execution.arrow.pyspark.fallback.enabled", "true")
        # Reduz paralelismo para evitar problemas de memória
        .config("spark.executor.cores", "1")
        .config("spark.driver.memory", "2g")
        .getOrCreate()
    )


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

    for table in tables:
        logger.info(f"Lendo tabela: {table}")
        dfs[table] = (
            spark.read.format("jdbc")
            .option("url", PG_URL)
            .option("dbtable", table)
            .option("user", PG_USER)
            .option("password", PG_PASS)
            .option("driver", "org.postgresql.Driver")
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
    mongo_uri = (
        f"mongodb://{MONGO_USER}:{MONGO_PASS}@{MONGO_HOST}:{MONGO_PORT}/"
        "?authSource=admin"
    )
    client = MongoClient(mongo_uri)
    db = client["sicoop_logs"]
    collection = db["interacoes"]

    # Ler todos os documentos
    documents = list(collection.find())
    client.close()

    if not documents:
        logger.warning("MongoDB: Nenhum documento encontrado!")
        return []

    # Converter para lista de tuplas
    records = []
    for doc in documents:
        record = (
            str(doc.get("usuario_cpf", "")),
            str(doc.get("acao", "")),
            str(doc.get("plataforma", "")),
            doc.get("timestamp"),
            str(doc.get("detalhes", {}).get("ip", "")),
            str(doc.get("detalhes", {}).get("session_id", "")),
        )
        records.append(record)

    logger.info(f"MongoDB: {len(records)} registros extraídos.")

    return records


def extract_mongo_data(spark: SparkSession) -> DataFrame:
    """Extrai logs de interação do MongoDB (Camada Bronze).

    Lê a collection sicoop_logs.interacoes que contém histórico
    de interações dos associados (login, view_statement, etc).

    Utiliza PyMongo para leitura e cria DataFrame Spark diretamente
    usando schema explícito (evita problemas de serialização).

    Args:
        spark: SparkSession ativa.

    Returns:
        DataFrame com os logs de interação.
    """
    logger.info("Extraindo dados do MongoDB (interacoes)...")

    # Conectar ao MongoDB usando PyMongo
    mongo_uri = (
        f"mongodb://{MONGO_USER}:{MONGO_PASS}@{MONGO_HOST}:{MONGO_PORT}/"
        "?authSource=admin"
    )
    client = MongoClient(mongo_uri)
    db = client["sicoop_logs"]
    collection = db["interacoes"]

    # Ler todos os documentos
    documents = list(collection.find())
    client.close()

    if not documents:
        logger.warning("MongoDB: Nenhum documento encontrado!")
        # Retornar DataFrame vazio com schema esperado
        from pyspark.sql.types import (
            StringType,
            StructField,
            StructType,
            TimestampType,
        )

        schema = StructType(
            [
                StructField("usuario_cpf", StringType(), True),
                StructField("acao", StringType(), True),
                StructField("plataforma", StringType(), True),
                StructField("timestamp", TimestampType(), True),
                StructField("ip", StringType(), True),
                StructField("session_id", StringType(), True),
            ]
        )
        return spark.createDataFrame([], schema)

    # Converter para lista de tuplas (evita problemas de serialização)
    records = []
    for doc in documents:
        record = (
            str(doc.get("usuario_cpf", "")),
            str(doc.get("acao", "")),
            str(doc.get("plataforma", "")),
            doc.get("timestamp"),
            str(doc.get("detalhes", {}).get("ip", "")),
            str(doc.get("detalhes", {}).get("session_id", "")),
        )
        records.append(record)

    # Criar DataFrame com schema explícito
    from pyspark.sql.types import (
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    schema = StructType(
        [
            StructField("usuario_cpf", StringType(), True),
            StructField("acao", StringType(), True),
            StructField("plataforma", StringType(), True),
            StructField("timestamp", TimestampType(), True),
            StructField("ip", StringType(), True),
            StructField("session_id", StringType(), True),
        ]
    )

    df_mongo = spark.createDataFrame(records, schema)

    logger.info(f"MongoDB: {len(records)} registros extraídos.")

    return df_mongo


def transform_silver(dfs: dict[str, DataFrame]) -> DataFrame:
    """Aplica regras de negócio, limpeza e anonimização (Camada Silver)."""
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
    df_silver = df_silver.withColumn(
        "is_suspicious",
        when(
            (col("tipo_movimento") == "Credito") & (col("valor") < 0), lit(True)
        ).otherwise(lit(False)),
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


def transform_mongo_silver(df_mongo: DataFrame) -> DataFrame:
    """Transforma logs do MongoDB para camada Silver.

    Aplica anonimização do CPF conforme LGPD.

    Args:
        df_mongo: DataFrame bruto do MongoDB (já com campos flat).

    Returns:
        DataFrame transformado com CPF anonimizado.
    """
    logger.info("Transformando dados do MongoDB para Silver...")

    # Anonimização do CPF (LGPD)
    df_silver = df_mongo.withColumn("cpf_hash", sha2(col("usuario_cpf"), 256))

    # Selecionar campos relevantes (já estão flat da extração)
    df_silver = df_silver.select(
        col("cpf_hash"),
        col("acao"),
        col("plataforma"),
        col("timestamp"),
        col("ip"),
        col("session_id"),
        current_timestamp().alias("processed_at"),
    )

    return df_silver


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
    import hashlib

    pdf["cpf_hash"] = pdf["usuario_cpf"].apply(
        lambda x: hashlib.sha256(str(x).encode()).hexdigest()
    )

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


def load_data(
    df_silver: DataFrame,
    df_gold: DataFrame,
    mongo_records: list | None = None,
    pdf_mongo_gold: pd.DataFrame | None = None,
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
        import hashlib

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
            lambda x: hashlib.sha256(str(x).encode()).hexdigest()
        )
        pdf_silver = pdf_silver.drop(columns=["usuario_cpf"])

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


def run_pipeline(output_path: str = "data_lake") -> None:
    """Executa o pipeline ETL completo.

    Fluxo:
    1. Extrai dados do PostgreSQL (associados, contas, movimentacoes)
    2. Extrai dados do MongoDB (interacoes)
    3. Transforma para camada Silver (anonimização, validação)
    4. Cria camada Gold (agregações analíticas)
    5. Persiste em Parquet e CSV

    Args:
        output_path: Diretório base para o Data Lake.
    """
    logger.info("=" * 60)
    logger.info("    SICOOP ETL PIPELINE - INICIANDO")
    logger.info("=" * 60)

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
        logger.info("  - delivery/relatorio_transacoes (CSV)")
        logger.info("  - delivery/relatorio_interacoes (CSV)")
        logger.info("")
        logger.info("Delta Lake habilitado para versionamento de dados!")

    except Exception as e:
        logger.error(f"Falha no pipeline: {e}")
        raise
    finally:
        spark.stop()
        logger.info("Spark Session encerrada.")


if __name__ == "__main__":
    run_pipeline()
