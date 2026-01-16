"""
Filename: logging.py
Author: Axel Patrick Chepanski Gonzaga

Módulo de Logging Estruturado para o Pipeline ETL.
Fornece configuração centralizada de logging com formatação estruturada,
suporte a diferentes níveis e formatação consistente em todo o projeto.
"""

from datetime import datetime
import logging
from pathlib import Path
import sys
from typing import Optional


def setup_logging(
    level: str = "INFO",
    log_file: Optional[str] = None,
    format_string: Optional[str] = None,
) -> logging.Logger:
    """Configura logging estruturado para o projeto.

    Args:
        level: Nível de logging (DEBUG, INFO, WARNING, ERROR, CRITICAL).
        log_file: Caminho opcional para arquivo de log.
        format_string: Formato customizado (opcional).

    Returns:
        Logger configurado.
    """
    # Converter string para nível de logging
    log_level = getattr(logging, level.upper(), logging.INFO)

    # Formato padrão estruturado
    if format_string is None:
        format_string = (
            "%(asctime)s - %(name)s - %(levelname)s - "
            "[%(filename)s:%(lineno)d] - %(message)s"
        )

    # Configurar formato
    formatter = logging.Formatter(format_string, datefmt="%Y-%m-%d %H:%M:%S")

    # Obter logger raiz
    root_logger = logging.getLogger()
    root_logger.setLevel(log_level)

    # Remover handlers existentes para evitar duplicação
    root_logger.handlers.clear()

    # Handler para console (stdout)
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setLevel(log_level)
    console_handler.setFormatter(formatter)
    root_logger.addHandler(console_handler)

    # Handler para arquivo (se especificado)
    if log_file:
        log_path = Path(log_file)
        log_path.parent.mkdir(parents=True, exist_ok=True)

        file_handler = logging.FileHandler(log_file, encoding="utf-8")
        file_handler.setLevel(log_level)
        file_handler.setFormatter(formatter)
        root_logger.addHandler(file_handler)

    return root_logger


def get_logger(name: str) -> logging.Logger:
    """Retorna um logger configurado para o módulo especificado.

    Args:
        name: Nome do módulo (geralmente __name__).

    Returns:
        Logger configurado.
    """
    return logging.getLogger(name)


def setup_pipeline_logging(
    output_path: str = "data_lake",
    level: str = "INFO",
) -> logging.Logger:
    """Configura logging específico para o pipeline ETL.

    Cria arquivo de log no diretório de output com timestamp.

    Args:
        output_path: Diretório base do Data Lake.
        level: Nível de logging.

    Returns:
        Logger configurado.
    """
    # Criar diretório de logs
    logs_dir = Path(output_path) / "logs"
    logs_dir.mkdir(parents=True, exist_ok=True)

    # Nome do arquivo com timestamp
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    log_file = logs_dir / f"pipeline_{timestamp}.log"

    return setup_logging(level=level, log_file=str(log_file))


def setup_data_generator_logging(level: str = "INFO") -> logging.Logger:
    """Configura logging específico para o gerador de dados.

    Args:
        level: Nível de logging.

    Returns:
        Logger configurado.
    """
    return setup_logging(level=level)


# Configuração padrão ao importar o módulo
# Pode ser sobrescrita pelos scripts se necessário
if not logging.getLogger().handlers:
    setup_logging()
