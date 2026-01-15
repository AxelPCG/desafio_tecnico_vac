import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, DateType
from datetime import date
from etl.jobs.pipeline import transform_silver

@pytest.fixture(scope="session")
def spark():
    """Cria uma sessão Spark leve para testes."""
    return (
        SparkSession.builder
        .master("local[1]")
        .appName("TestSicoopETL")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )

def test_transform_silver_anonymization_and_suspicious(spark):
    """
    Testa se a função transform_silver:
    1. Realiza o Join corretamente.
    2. Anonimiza CPF e Nome.
    3. Marca transações suspeitas (Crédito Negativo).
    """
    
    # 1. MOCK DE DADOS (Dados Falsos Controlados)
    
    # Associados
    schema_assoc = StructType([
        StructField("id", IntegerType(), True),
        StructField("nome", StringType(), True),
        StructField("sobrenome", StringType(), True),
        StructField("cpf", StringType(), True)
    ])
    data_assoc = [(1, "Joao", "Silva", "111.111.111-11")]
    df_assoc = spark.createDataFrame(data_assoc, schema_assoc)

    # Contas
    schema_contas = StructType([
        StructField("id", IntegerType(), True),
        StructField("id_associado", IntegerType(), True),
        StructField("tipo_conta", StringType(), True),
        StructField("agencia", StringType(), True),
        StructField("numero_conta", StringType(), True)
    ])
    data_contas = [(10, 1, "Corrente", "0001", "12345-6")]
    df_contas = spark.createDataFrame(data_contas, schema_contas)

    # Movimentações
    # Caso 1: Crédito Positivo (Normal)
    # Caso 2: Crédito Negativo (SUSPEITO!)
    schema_movs = StructType([
        StructField("id", IntegerType(), True),
        StructField("id_conta", IntegerType(), True),
        StructField("tipo_movimento", StringType(), True),
        StructField("valor", DoubleType(), True),
        StructField("data_movimento", DateType(), True),
        StructField("descricao", StringType(), True)
    ])
    data_movs = [
        (100, 10, "Credito", 500.0, date(2024, 1, 1), "Deposito Normal"),
        (101, 10, "Credito", -100.0, date(2024, 1, 2), "Deposito Estranho"),
    ]
    df_movs = spark.createDataFrame(data_movs, schema_movs)

    # Dicionário de entrada
    dfs_input = {
        "associados": df_assoc,
        "contas": df_contas,
        "movimentacoes": df_movs
    }

    # 2. EXECUÇÃO
    df_result = transform_silver(dfs_input)

    # 3. VALIDAÇÕES (Asserts)
    
    # Coletar resultados para lista Python
    rows = df_result.orderBy("movimentacao_id").collect()
    
    assert len(rows) == 2, "Deveria retornar 2 linhas após o join"

    # Validação de Anonimização (LGPD)
    row_normal = rows[0]
    assert row_normal["cpf_hash"] != "111.111.111-11", "CPF deveria estar hashado!"
    assert len(row_normal["cpf_hash"]) == 64, "Hash SHA-256 deve ter 64 caracteres"
    assert row_normal["nome_hash"] != "Joao Silva", "Nome deveria estar hashado!"

    # Validação de Regra de Negócio (Suspeito)
    # Linha 1: Credito 500.0 -> Suspicious = False
    assert rows[0]["movimentacao_id"] == 100
    assert rows[0]["is_suspicious"] is False, "Transação normal marcada incorretamente"

    # Linha 2: Credito -100.0 -> Suspicious = True
    assert rows[1]["movimentacao_id"] == 101
    assert rows[1]["is_suspicious"] is True, "Transação suspeita NÃO foi detectada"