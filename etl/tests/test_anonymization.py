"""
Filename: test_anonymization.py
Created Date: Friday, January 16th 2026, 5:06:59 pm
Author: Axel Patrick Chepanski Gonzaga

Testes unitários para funções de anonimização.
Testa a anonimização de dados sensíveis (CPF, Nome) usando SHA-256
conforme requisitos de LGPD.
"""

import hashlib

from etl.jobs.transformation import anonymize_cpf_pandas


def test_anonymize_cpf_pandas_basic():
    """Testa anonimização básica de CPF."""
    cpf = "111.111.111-11"
    hash_result = anonymize_cpf_pandas(cpf)

    # Verificar que retorna string
    assert isinstance(hash_result, str), "Deveria retornar string"

    # Verificar que é hash SHA-256 (64 caracteres hex)
    assert len(hash_result) == 64, "Hash SHA-256 deve ter 64 caracteres"

    # Verificar que é diferente do original
    assert hash_result != cpf, "Hash deve ser diferente do CPF original"


def test_anonymize_cpf_pandas_deterministic():
    """Testa que a mesma entrada sempre gera o mesmo hash (determinístico)."""
    cpf = "222.222.222-22"
    hash1 = anonymize_cpf_pandas(cpf)
    hash2 = anonymize_cpf_pandas(cpf)
    hash3 = anonymize_cpf_pandas(cpf)

    # Mesmo CPF deve gerar mesmo hash
    assert hash1 == hash2 == hash3, "Hash deve ser determinístico"


def test_anonymize_cpf_pandas_different_inputs():
    """Testa que CPFs diferentes geram hashes diferentes."""
    cpf1 = "111.111.111-11"
    cpf2 = "222.222.222-22"
    cpf3 = "333.333.333-33"

    hash1 = anonymize_cpf_pandas(cpf1)
    hash2 = anonymize_cpf_pandas(cpf2)
    hash3 = anonymize_cpf_pandas(cpf3)

    # CPFs diferentes devem gerar hashes diferentes
    assert hash1 != hash2, "CPFs diferentes devem gerar hashes diferentes"
    assert hash1 != hash3, "CPFs diferentes devem gerar hashes diferentes"
    assert hash2 != hash3, "CPFs diferentes devem gerar hashes diferentes"


def test_anonymize_cpf_pandas_with_special_chars():
    """Testa anonimização com CPF contendo caracteres especiais."""
    cpf_with_dots = "111.111.111-11"
    cpf_without_dots = "11111111111"

    hash_with_dots = anonymize_cpf_pandas(cpf_with_dots)
    hash_without_dots = anonymize_cpf_pandas(cpf_without_dots)

    # CPFs formatados diferente devem gerar hashes diferentes
    assert hash_with_dots != hash_without_dots, (
        "CPFs com formatação diferente devem gerar hashes diferentes"
    )


def test_anonymize_cpf_pandas_empty_string():
    """Testa anonimização de string vazia."""
    empty_cpf = ""
    hash_result = anonymize_cpf_pandas(empty_cpf)

    # Deve retornar hash válido mesmo para string vazia
    assert isinstance(hash_result, str), "Deveria retornar string"
    assert len(hash_result) == 64, "Hash SHA-256 deve ter 64 caracteres"


def test_anonymize_cpf_pandas_sha256_algorithm():
    """Testa que o algoritmo usado é realmente SHA-256."""
    cpf = "123.456.789-00"
    hash_result = anonymize_cpf_pandas(cpf)

    # Calcular hash esperado manualmente
    expected_hash = hashlib.sha256(cpf.encode()).hexdigest()

    assert hash_result == expected_hash, "Deveria usar algoritmo SHA-256"


def test_anonymize_cpf_pandas_none_handling():
    """Testa comportamento com None (deve converter para string)."""
    # A função deve lidar com None convertendo para string
    hash_result = anonymize_cpf_pandas(None)

    # Deve retornar hash válido
    assert isinstance(hash_result, str), "Deveria retornar string"
    assert len(hash_result) == 64, "Hash SHA-256 deve ter 64 caracteres"
