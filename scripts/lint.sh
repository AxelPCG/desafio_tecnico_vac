#!/bin/bash
# Script para executar lint usando o Python do venv
# Funciona mesmo sem uv no PATH

set -e

# Carregar detecção de ambiente
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/detect_env.sh"

# Verificar Python
if ! check_python; then
    exit 1
fi

echo "Executando ruff check..." >&2
"$PYTHON_VENV" -m ruff check . --fix

if [ $? -ne 0 ]; then
    echo "Lint encontrou problemas!" >&2
    exit 1
fi

echo "Lint concluído com sucesso!" >&2
