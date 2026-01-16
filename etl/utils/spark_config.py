"""
Filename: spark_config.py
Author: Axel Patrick Chepanski Gonzaga

Módulo de Configuração do Spark para o Pipeline ETL.
Gerencia configuração do ambiente Windows e criação da SparkSession.
"""

import os
import shutil
import sys
import urllib.request

from pyspark.sql import SparkSession

from etl.utils.logging import get_logger

logger = get_logger(__name__)

# Flag para garantir que setup_windows_environment() execute apenas uma vez
_windows_env_setup = False


def setup_windows_environment() -> None:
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
            url = (
                "https://github.com/cdarlint/winutils/raw/master/"
                "hadoop-3.2.2/bin/winutils.exe"
            )
            urllib.request.urlretrieve(url, winutils_path)
            logger.info("winutils.exe baixado com sucesso.")
        except Exception as e:
            logger.error(f"Falha ao baixar winutils.exe: {e}")

    # Download hadoop.dll (ESSENCIAL PARA O ERRO UnsatisfiedLinkError)
    if not os.path.exists(hadoop_dll_path):
        logger.info("hadoop.dll não encontrado. Baixando automaticamente...")
        try:
            url_dll = (
                "https://github.com/cdarlint/winutils/raw/master/"
                "hadoop-3.2.2/bin/hadoop.dll"
            )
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


def get_spark_session(app_name: str = "SicoopETL") -> SparkSession:
    """Inicializa a SparkSession com os drivers necessários.

    Configura automaticamente o ambiente Windows antes de criar a sessão
    (executa apenas uma vez por processo).

    Args:
        app_name: Nome da aplicação Spark.

    Returns:
        SparkSession configurada.
    """
    global _windows_env_setup

    # Configurar ambiente Windows apenas uma vez
    if not _windows_env_setup:
        setup_windows_environment()
        _windows_env_setup = True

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
