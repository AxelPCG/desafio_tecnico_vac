#!/bin/bash
# Script de Detecção de Ambiente Multiplataforma
# Detecta o sistema operacional e define variáveis de ambiente

# Detectar SO e definir caminho do Python
if [[ "$OSTYPE" == "msys" || "$OSTYPE" == "win32" || "$OSTYPE" == "cygwin" ]]; then
    PYTHON_VENV=".venv/Scripts/python.exe"
    IS_WINDOWS=true
else
    PYTHON_VENV=".venv/bin/python"
    IS_WINDOWS=false
fi

# Exportar variáveis para uso em outros scripts
export PYTHON_VENV
export IS_WINDOWS

# Função para verificar se o Python existe
check_python() {
    if [ ! -f "$PYTHON_VENV" ]; then
        echo "Erro: Ambiente virtual não encontrado em $PYTHON_VENV" >&2
        echo "Execute: uv sync" >&2
        return 1
    fi
    return 0
}
