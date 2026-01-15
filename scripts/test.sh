#!/bin/bash
# Script para executar testes usando pytest
# Funciona mesmo sem uv no PATH

set -e

# Carregar detecção de ambiente
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/detect_env.sh"

# Verificar Python
if ! check_python; then
    exit 1
fi

# Verifica se pytest está instalado
if ! "$PYTHON_VENV" -m pytest --version >/dev/null 2>&1; then
    echo "Erro: pytest não está instalado. Execute 'uv sync' primeiro." >&2
    exit 1
fi

# Executa os testes
echo "Executando testes..." >&2
echo "" >&2

TEST_PATH="${1:-etl/tests}"
"$PYTHON_VENV" -m pytest "$TEST_PATH"

if [ $? -ne 0 ]; then
    echo "" >&2
    echo "Alguns testes falharam!" >&2
    exit 1
fi

echo "" >&2
echo "Todos os testes passaram!" >&2
