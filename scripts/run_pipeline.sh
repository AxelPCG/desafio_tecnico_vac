#!/bin/bash
# =============================================================================
# Script de Execução do Pipeline ETL - SiCooperative LTDA
# =============================================================================
# Autor: Axel Patrick Chepanski Gonzaga
# Descrição: Script automatizado para execução do pipeline ETL completo.
#            Inclui verificação de dependências, geração de dados e execução.
# =============================================================================

set -e

# Carregar detecção de ambiente
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/detect_env.sh"

# Detectar comando docker compose (novo) vs docker-compose (legado)
detect_docker_compose() {
    if command -v docker &> /dev/null && docker compose version &> /dev/null; then
        echo "docker compose"
    elif command -v docker-compose &> /dev/null; then
        echo "docker-compose"
    else
        echo ""
    fi
}

DOCKER_COMPOSE_CMD=$(detect_docker_compose)

# Parse de argumentos
GENERATE_DATA=false
SKIP_DOCKER=false
OUTPUT_PATH="data_lake"
CSV_PATH=""

while [[ $# -gt 0 ]]; do
    case $1 in
        --generate-data|-g)
            GENERATE_DATA=true
            shift
            ;;
        --skip-docker|-s)
            SKIP_DOCKER=true
            shift
            ;;
        --output-path|-o)
            OUTPUT_PATH="$2"
            shift 2
            ;;
        --csv-path|-c)
            CSV_PATH="$2"
            shift 2
            ;;
        *)
            echo "Opção desconhecida: $1" >&2
            echo "Uso: $0 [--generate-data] [--skip-docker] [--output-path PATH] [--csv-path PATH]" >&2
            exit 1
            ;;
    esac
done

# Funções de output colorido
info() { echo -e "\033[0;36m[INFO]\033[0m $*" >&2; }
success() { echo -e "\033[0;32m[OK]\033[0m $*" >&2; }
warning() { echo -e "\033[0;33m[WARN]\033[0m $*" >&2; }
error() { echo -e "\033[0;31m[ERROR]\033[0m $*" >&2; }

echo ""
echo "============================================================" >&2
echo "    SICOOP ETL PIPELINE - EXECUÇÃO AUTOMATIZADA" >&2
echo "============================================================" >&2
echo ""

# =============================================================================
# 1. VERIFICAÇÃO DE DEPENDÊNCIAS
# =============================================================================

info "Verificando dependências..."

# Verificar Python
if ! check_python; then
    exit 1
fi
success "Python encontrado: $PYTHON_VENV"

# Verificar Java
if command -v java >/dev/null 2>&1; then
    JAVA_VERSION=$(java -version 2>&1 | head -n 1)
    success "Java encontrado: $JAVA_VERSION"
else
    warning "Java não encontrado no PATH. O pipeline tentará configurar automaticamente."
fi

# =============================================================================
# 2. VERIFICAÇÃO DO DOCKER (Opcional)
# =============================================================================

if [ "$SKIP_DOCKER" = false ]; then
    info "Verificando containers Docker..."
    
    # Verificar se Docker Compose está disponível
    if [ -z "$DOCKER_COMPOSE_CMD" ]; then
        error "Docker Compose não encontrado!"
        echo ""
        echo "Instale o Docker seguindo as instruções em:"
        echo "  https://docs.docker.com/get-docker/"
        echo ""
        echo "Ou execute com --skip-docker se os bancos já estiverem rodando."
        exit 1
    fi
    
    POSTGRES_RUNNING=$(docker ps --filter "name=sicoop_postgres" --format "{{.Names}}" 2>/dev/null || echo "")
    MONGO_RUNNING=$(docker ps --filter "name=sicoop_mongo" --format "{{.Names}}" 2>/dev/null || echo "")
    
    if [ -z "$POSTGRES_RUNNING" ] || [ -z "$MONGO_RUNNING" ]; then
        warning "Containers não estão rodando. Iniciando..."
        $DOCKER_COMPOSE_CMD up -d
        
        info "Aguardando containers ficarem healthy (30s)..."
        sleep 30
    fi
    
    # Verificar novamente
    POSTGRES_RUNNING=$(docker ps --filter "name=sicoop_postgres" --format "{{.Names}}" 2>/dev/null || echo "")
    MONGO_RUNNING=$(docker ps --filter "name=sicoop_mongo" --format "{{.Names}}" 2>/dev/null || echo "")
    
    if [ -n "$POSTGRES_RUNNING" ]; then
        success "PostgreSQL rodando: $POSTGRES_RUNNING"
    else
        error "PostgreSQL não está rodando!"
        exit 1
    fi
    
    if [ -n "$MONGO_RUNNING" ]; then
        success "MongoDB rodando: $MONGO_RUNNING"
    else
        error "MongoDB não está rodando!"
        exit 1
    fi
fi

# =============================================================================
# 3. GERAÇÃO DE DADOS (Opcional)
# =============================================================================

if [ "$GENERATE_DATA" = true ]; then
    info "Gerando dados sintéticos..."
    "$PYTHON_VENV" data_generator/generate_data.py
    
    if [ $? -ne 0 ]; then
        error "Falha na geração de dados!"
        exit 1
    fi
    success "Dados gerados com sucesso!"
fi

# =============================================================================
# 4. EXECUÇÃO DO PIPELINE ETL
# =============================================================================

echo ""
echo "============================================================" >&2
echo "    INICIANDO PIPELINE ETL" >&2
echo "============================================================" >&2
echo ""

START_TIME=$(date +%s)

# Construir argumentos do pipeline
PIPELINE_ARGS="--output-path $OUTPUT_PATH"

if [ -n "$CSV_PATH" ]; then
    PIPELINE_ARGS="$PIPELINE_ARGS --csv-path $CSV_PATH"
    info "CSV será salvo em: $CSV_PATH"
fi

info "Executando: $PYTHON_VENV -m etl.jobs.pipeline $PIPELINE_ARGS"

"$PYTHON_VENV" -m etl.jobs.pipeline $PIPELINE_ARGS

EXIT_CODE=$?
END_TIME=$(date +%s)
DURATION=$((END_TIME - START_TIME))

echo ""
if [ $EXIT_CODE -eq 0 ]; then
    echo "============================================================" >&2
    echo "    PIPELINE CONCLUÍDO COM SUCESSO!" >&2
    echo "============================================================" >&2
    echo ""
    success "Duração total: ${DURATION} segundos"
    success "Output: $OUTPUT_PATH/"
    if [ -n "$CSV_PATH" ]; then
        success "CSV Path: $CSV_PATH/"
    fi
    echo ""
    info "Estrutura do Data Lake:"
    if [ -d "$OUTPUT_PATH" ]; then
        find "$OUTPUT_PATH" -type d | while read -r dir; do
            echo "  - ${dir#$(pwd)/}" >&2
        done
    fi
else
    echo "============================================================" >&2
    echo "    PIPELINE FALHOU!" >&2
    echo "============================================================" >&2
    error "Exit code: $EXIT_CODE"
    exit $EXIT_CODE
fi

echo ""
