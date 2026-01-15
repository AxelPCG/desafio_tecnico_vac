#!/bin/bash
# Script para executar lint e format
# Funciona mesmo sem uv no PATH

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

echo "=== Executando lint e format ===" >&2

# Executa lint
"$SCRIPT_DIR/lint.sh"
if [ $? -ne 0 ]; then
    exit 1
fi

# Executa format
"$SCRIPT_DIR/format.sh"
if [ $? -ne 0 ]; then
    exit 1
fi

echo "" >&2
echo "=== Tudo concluído com sucesso! ===" >&2
