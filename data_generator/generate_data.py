"""
Filename: generate_data.py
Created Date: Wednesday, January 14th 2026, 5:06:59 pm
Author: Axel Patrick Chepanski Gonzaga

Este script gera dados sintéticos
para popular bancos de dados PostgreSQL e MongoDB.
Utiliza a biblioteca Faker para criar dados realistas.
"""

import os
from pathlib import Path
import random
import sys

from dotenv import load_dotenv
from faker import Faker
import psycopg2
from pymongo import MongoClient

# Adicionar raiz ao path para imports
ROOT_DIR = Path(__file__).parent.parent
sys.path.insert(0, str(ROOT_DIR))

# Importar módulo de logging estruturado
from etl.utils.logging import (  # noqa: E402
    get_logger,
    setup_data_generator_logging,
)

# Carrega variáveis de ambiente do arquivo .env se existir
load_dotenv()

# Configuração de Logs Estruturado
setup_data_generator_logging(level="INFO")
logger = get_logger(__name__)

# Configurações Defaults (Coincidem com docker-compose.yml)
DEFAULT_DB_HOST = "localhost"
DEFAULT_DB_PORT = "5433"
DEFAULT_DB_NAME = "sicoop_db"
DEFAULT_DB_USER = "admin"
DEFAULT_DB_PASS = "password123"

DEFAULT_MONGO_HOST = "localhost"
DEFAULT_MONGO_PORT = "27018"
DEFAULT_MONGO_USER = "admin"
DEFAULT_MONGO_PASS = "password123"

# Configurações PostgreSQL (Prioridade: Env Var > Default)
PG_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", DEFAULT_DB_HOST),
    "port": int(os.getenv("POSTGRES_PORT", DEFAULT_DB_PORT)),
    "database": os.getenv("POSTGRES_DB", DEFAULT_DB_NAME),
    "user": os.getenv("POSTGRES_USER", DEFAULT_DB_USER),
    "password": os.getenv("POSTGRES_PASSWORD", DEFAULT_DB_PASS),
}

# Configurações MongoDB
mongo_user = os.getenv("MONGO_USER", DEFAULT_MONGO_USER)
mongo_pass = os.getenv("MONGO_PASSWORD", DEFAULT_MONGO_PASS)
mongo_host = os.getenv("MONGO_HOST", DEFAULT_MONGO_HOST)
mongo_port = os.getenv("MONGO_PORT", DEFAULT_MONGO_PORT)

MONGO_URI = (
    f"mongodb://{mongo_user}:{mongo_pass}@{mongo_host}:{mongo_port}/"
    "?authSource=admin"
)

# Inicializa Faker (Localização Brasil)
fake = Faker("pt_BR")


def get_postgres_connection():
    """Estabelece e retorna uma conexão com o banco de dados PostgreSQL.

    Returns:
        psycopg2.connection: Objeto de conexão ao banco de dados PostgreSQL.

    Raises:
        Exception: Se a conexão não puder ser estabelecida.
    """
    try:
        conn = psycopg2.connect(**PG_CONFIG)
        return conn
    except Exception as e:
        logger.error(f"Erro ao conectar no Postgres: {e}")
        raise


def get_mongo_collection():
    """Estabelece conexão com MongoDB e retorna a collection interacoes.

    Returns:
        pymongo.collection.Collection: Objeto da collection 'interacoes'.

    Raises:
        Exception: Se a conexão não puder ser estabelecida.
    """
    try:
        client = MongoClient(MONGO_URI)
        db = client["sicoop_logs"]
        return db["interacoes"]
    except Exception as e:
        logger.error(f"Erro ao conectar no MongoDB: {e}")
        raise


def create_tables(conn):
    """Cria a estrutura DDL no Postgres."""
    commands = [
        """
        DROP TABLE IF EXISTS movimentacoes;
        DROP TABLE IF EXISTS contas;
        DROP TABLE IF EXISTS associados;
        """,
        """
        CREATE TABLE associados (
            id SERIAL PRIMARY KEY,
            nome VARCHAR(100) NOT NULL,
            sobrenome VARCHAR(100) NOT NULL,
            cpf VARCHAR(14) UNIQUE NOT NULL, -- Formato XXX.XXX.XXX-XX
            email VARCHAR(100),
            data_nascimento DATE,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        """,
        """
        CREATE TABLE contas (
            id SERIAL PRIMARY KEY,
            id_associado INTEGER REFERENCES associados(id),
            tipo_conta VARCHAR(20) CHECK (
                tipo_conta IN ('Corrente', 'Poupanca', 'Investimento')
            ),
            agencia VARCHAR(10),
            numero_conta VARCHAR(20) UNIQUE,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        """,
        """
        CREATE TABLE movimentacoes (
            id SERIAL PRIMARY KEY,
            id_conta INTEGER REFERENCES contas(id),
            tipo_movimento VARCHAR(20), -- Debito, Credito, PIX
            valor DECIMAL(10, 2),
            data_movimento TIMESTAMP,
            descricao TEXT
        )
        """,
    ]

    cur = conn.cursor()
    for command in commands:
        cur.execute(command)
    conn.commit()
    cur.close()
    logger.info("Tabelas recriadas com sucesso no Postgres.")


def generate_postgres_data(
    conn, num_associados=50, max_movimentacoes_por_conta=20
):
    """Gera dados sintéticos para o banco de dados PostgreSQL.

    Cria registros de associados, contas e movimentacoes com
    dados brasileiros realistas. Inclui problemas intencionais de
    qualidade de dados para fins de teste.

    Args:
        conn: Objeto de conexão PostgreSQL.
        num_associados: Número de associados a gerar (padrão: 50).
        max_movimentacoes_por_conta: Máximo de movimentações por conta
            (padrão: 20).
    """
    cur = conn.cursor()

    associados_ids = []
    contas_ids = []

    logger.info(f"Gerando {num_associados} associados...")

    # 1. Gerar Associados
    for _ in range(num_associados):
        nome = fake.first_name()
        sobrenome = fake.last_name()
        cpf = fake.cpf()
        email = fake.email()
        data_nasc = fake.date_of_birth(minimum_age=18, maximum_age=90)

        cur.execute(
            "INSERT INTO associados (nome, sobrenome, cpf, email, "
            "data_nascimento) VALUES (%s, %s, %s, %s, %s) RETURNING id",
            (nome, sobrenome, cpf, email, data_nasc),
        )
        associado_id = cur.fetchone()[0]
        associados_ids.append(associado_id)

        # 2. Gerar Contas para o Associado (1 a 2 contas por pessoa)
        for _ in range(random.randint(1, 2)):
            tipo = random.choice(["Corrente", "Poupanca", "Investimento"])
            agencia = str(random.randint(1000, 9999))
            conta_num = (
                str(random.randint(10000, 99999))
                + "-"
                + str(random.randint(0, 9))
            )

            # Tentar inserir (ignora duplicatas de numero_conta
            # por simplicidade aqui)
            try:
                cur.execute(
                    "INSERT INTO contas (id_associado, tipo_conta, "
                    "agencia, numero_conta) VALUES (%s, %s, %s, %s) "
                    "RETURNING id",
                    (associado_id, tipo, agencia, conta_num),
                )
                conta_id = cur.fetchone()[0]
                contas_ids.append(conta_id)
            except psycopg2.Error:
                conn.rollback()
                continue

    conn.commit()
    logger.info(f"Geradas {len(contas_ids)} contas.")

    # 3. Gerar Movimentações
    logger.info("Gerando movimentações financeiras...")
    count_movs = 0
    for conta_id in contas_ids:
        for _ in range(random.randint(5, max_movimentacoes_por_conta)):
            tipo_mov = random.choice(
                ["Debito", "Credito", "PIX_Enviado", "PIX_Recebido", "Boleto"]
            )

            # Geração de Valor
            valor = round(random.uniform(10.0, 5000.0), 2)

            # INSERÇÃO DE DADOS SUJOS (REQ DO DESAFIO):
            # Movimentações negativas para validação posterior
            # 5% de chance de gerar um valor negativo em uma transação
            # que não deveria ser (ex: Credito negativo)
            if random.random() < 0.05:
                valor = valor * -1

            # Se for débito/saída, garantimos que é negativo
            # (regra de negócio normal)
            if tipo_mov in ["Debito", "PIX_Enviado", "Boleto"] and valor > 0:
                valor = valor * -1

            data_mov = fake.date_time_between(start_date="-1y", end_date="now")
            desc = f"Transacao referente a {tipo_mov}"

            cur.execute(
                "INSERT INTO movimentacoes (id_conta, tipo_movimento, "
                "valor, data_movimento, descricao) VALUES "
                "(%s, %s, %s, %s, %s)",
                (conta_id, tipo_mov, valor, data_mov, desc),
            )
            count_movs += 1

    conn.commit()
    cur.close()
    logger.info(f"Total de movimentações geradas: {count_movs}")


def generate_mongo_data(collection, num_records=200):
    """Gera logs de interação sintéticos para o MongoDB.

    Cria documentos de log com ações de usuários, plataformas e metadados.
    Limpa a collection existente antes de inserir novos registros.

    Args:
        collection: Objeto da collection MongoDB.
        num_records: Número de registros de log a gerar (padrão: 200).
    """
    logger.info("Gerando logs de interação no MongoDB...")
    # Limpa coleção anterior
    collection.delete_many({})

    actions = [
        "login",
        "view_statement",
        "transfer_error",
        "update_profile",
        "logout",
    ]
    platforms = ["iOS", "Android", "Web"]

    logs = []
    for _ in range(num_records):
        # Em um cenário real, ligariamos com o ID,
        # mas aqui simulamos sistemas desconexos
        doc = {
            "usuario_cpf": fake.cpf(),
            "acao": random.choice(actions),
            "plataforma": random.choice(platforms),
            "timestamp": fake.date_time_between(
                start_date="-1y", end_date="now"
            ),
            "detalhes": {
                "ip": fake.ipv4(),
                "session_id": fake.uuid4(),
                "lat": str(fake.latitude()),
                "long": str(fake.longitude()),
            },
        }
        logs.append(doc)

    collection.insert_many(logs)
    logger.info(f"{len(logs)} logs inseridos no MongoDB.")


if __name__ == "__main__":
    logger.info(">>> Iniciando processo de Geração de Dados <<<")

    # 1. Postgres Flow
    pg_conn = get_postgres_connection()
    try:
        create_tables(pg_conn)
        generate_postgres_data(pg_conn)
    finally:
        pg_conn.close()

    # 2. Mongo Flow
    mongo_coll = get_mongo_collection()
    generate_mongo_data(mongo_coll)

    logger.info(">>> Geração de dados concluída com sucesso! <<<")
