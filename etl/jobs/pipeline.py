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
from typing import Dict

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

    logger.info(">>> Ambiente Windows detectado. Configurando dependências... <<<")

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
            logger.warning("Java não encontrado no PATH! Instale o JDK 11 ou 17.")

    # 3. Solução Definitiva para HADOOP_HOME e winutils.exe
    # O Spark no Windows precisa do winutils.exe E do hadoop.dll para gerenciar arquivos IO.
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
            logger.info(f"winutils.exe baixado com sucesso.")
        except Exception as e:
            logger.error(f"Falha ao baixar winutils.exe: {e}")

    # Download hadoop.dll (ESSENCIAL PARA O ERRO UnsatisfiedLinkError)
    if not os.path.exists(hadoop_dll_path):
        logger.info("hadoop.dll não encontrado. Baixando automaticamente...")
        try:
            url_dll = "https://github.com/cdarlint/winutils/raw/master/hadoop-3.2.2/bin/hadoop.dll"
            urllib.request.urlretrieve(url_dll, hadoop_dll_path)
            logger.info(f"hadoop.dll baixado com sucesso.")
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

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col,
    when,
    lit,
    sha2,
    concat,
    current_timestamp,
    sum as _sum,
    count,
    avg,
)
from dotenv import load_dotenv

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
    
    # Pacotes Maven necessários para conectar no Postgres e Mongo
    packages = [
        "org.postgresql:postgresql:42.6.0",
        "org.mongodb.spark:mongo-spark-connector_2.12:10.2.1"
    ]
    
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.jars.packages", ",".join(packages))
        .config("spark.mongodb.read.connection.uri", MONGO_URI)
        .config("spark.mongodb.write.connection.uri", MONGO_URI)
        .config("spark.sql.shuffle.partitions", "4")
        # Correção extra para Windows: define diretório warehouse local seguro
        .config("spark.sql.warehouse.dir", f"file:///{os.getcwd().replace(os.sep, '/')}/spark-warehouse")
        # --- FIX DE REDE PARA WINDOWS ---
        # Força o Spark a usar loopback (localhost) e não o IP da rede (que pode mudar ou ser bloqueado)
        .config("spark.driver.host", "127.0.0.1") 
        .config("spark.driver.bindAddress", "127.0.0.1")
        # Define portas fixas para evitar bloqueio de Firewall em portas aleatórias
        .config("spark.blockManager.port", "10025")
        .config("spark.driver.port", "10026")
        .getOrCreate()
    )


def extract_relational_data(spark: SparkSession) -> Dict[str, DataFrame]:
    """Extrai tabelas do PostgreSQL (Camada Bronze)."""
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


def transform_silver(dfs: Dict[str, DataFrame]) -> DataFrame:
    """Aplica regras de negócio, limpeza e anonimização (Camada Silver)."""
    logger.info("Iniciando transformações da Camada Silver...")
    
    df_assoc = dfs["associados"]
    df_contas = dfs["contas"]
    df_movs = dfs["movimentacoes"]

    # 1. Join das tabelas
    df_joined = (
        df_movs.alias("m")
        .join(df_contas.alias("c"), col("m.id_conta") == col("c.id"), "inner")
        .join(df_assoc.alias("a"), col("c.id_associado") == col("a.id"), "inner")
    )

    # 2. Anonimização (LGPD)
    df_silver = df_joined.withColumn(
        "cpf_hash", sha2(col("a.cpf"), 256)
    ).withColumn(
        "nome_hash", sha2(concat(col("a.nome"), lit(" "), col("a.sobrenome")), 256)
    )

    # 3. Validação de Integridade (Dados Sujos)
    df_silver = df_silver.withColumn(
        "is_suspicious",
        when(
            (col("tipo_movimento") == "Credito") & (col("valor") < 0), lit(True)
        ).otherwise(lit(False))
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
        current_timestamp().alias("processed_at")
    )

    return final_df


def create_gold_layer(df_silver: DataFrame) -> DataFrame:
    """Cria agregações para análise de negócio (Camada Gold)."""
    logger.info("Criando agregações da Camada Gold...")
    
    df_gold = (
        df_silver.filter(col("is_suspicious") == False)
        .groupBy("tipo_conta", "tipo_movimento")
        .agg(
            _sum("valor").alias("valor_total"),
            avg("valor").alias("valor_medio"),
            count("movimentacao_id").alias("qtd_transacoes")
        )
        .orderBy("tipo_conta", "tipo_movimento")
    )
    
    return df_gold


def load_data(df_silver: DataFrame, df_gold: DataFrame, output_path: str = "data_lake"):
    """Escreve os dados transformados em disco."""
    logger.info(f"Escrevendo dados em: {output_path}")
    
    # Tratamento de caminho para garantir compatibilidade
    if os.path.exists(output_path):
        try:
            shutil.rmtree(output_path)
        except OSError as e:
            logger.warning(f"Não foi possível limpar diretório {output_path}: {e}")

    # 1. Salvar Silver
    (
        df_silver.write.mode("overwrite")
        .partitionBy("tipo_conta")
        .parquet(f"{output_path}/silver/movimentacoes")
    )
    logger.info("Camada Silver salva (Parquet).")

    # 2. Salvar Gold
    (
        df_gold.write.mode("overwrite")
        .parquet(f"{output_path}/gold/analitico_transacoes")
    )
    
    # CSV Único
    (
        df_gold.coalesce(1)
        .write.mode("overwrite")
        .option("header", "true")
        .csv(f"{output_path}/delivery/relatorio_final")
    )
    logger.info("Camada Gold salva (Parquet e CSV).")


def run_pipeline():
    spark = get_spark_session()
    
    try:
        relational_dfs = extract_relational_data(spark)
        df_silver = transform_silver(relational_dfs)
        
        suspicious_count = df_silver.filter(col("is_suspicious") == True).count()
        logger.info(f"Encontradas {suspicious_count} transações suspeitas (Integridade).")
        
        df_gold = create_gold_layer(df_silver)
        
        logger.info("Prévia da Camada Gold:")
        df_gold.show()
        
        load_data(df_silver, df_gold)
        
    except Exception as e:
        logger.error(f"Falha no pipeline: {e}")
        raise
    finally:
        spark.stop()
        logger.info("Pipeline finalizado.")


if __name__ == "__main__":
    run_pipeline()