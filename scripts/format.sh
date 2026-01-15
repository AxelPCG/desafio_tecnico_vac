#!/bin/bash
# Script para formatar código usando o Python do venv
# Funciona mesmo sem uv no PATH

set -e

# Carregar detecção de ambiente
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/detect_env.sh"

# Verificar Python
if ! check_python; then
    exit 1
fi

echo "Formatando código com ruff..." >&2
"$PYTHON_VENV" -m ruff format .

if [ $? -ne 0 ]; then
    echo "Erro ao formatar código!" >&2
    exit 1
fi

echo "Formatação concluída com sucesso!" >&2
