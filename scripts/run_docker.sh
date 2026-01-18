#!/bin/bash
# Script para executar o pipeline ETL via Docker (RECOMENDADO)
# Este método não requer Python ou Java instalados - apenas Docker

set -e

echo ""
echo "============================================================"
echo "    SICOOP ETL PIPELINE - EXECUÇÃO VIA DOCKER"
echo "============================================================"
echo ""
echo "[INFO] Este método não requer Python ou Java instalados."
echo "[INFO] Apenas Docker é necessário."
echo ""

# Verificar Docker
if ! command -v docker &> /dev/null; then
    echo "[ERRO] Docker não encontrado. Instale o Docker primeiro."
    exit 1
fi
echo "[OK] Docker encontrado"

# Verificar se Docker está rodando
if ! docker info &> /dev/null; then
    echo "[ERRO] Docker não está rodando. Inicie o Docker."
    exit 1
fi
echo "[OK] Docker está rodando"

echo ""
echo "============================================================"
echo "    PASSO 1: INICIANDO BANCOS DE DADOS"
echo "============================================================"

# Subir containers dos bancos
echo "[INFO] Iniciando PostgreSQL e MongoDB..."
docker-compose up -d postgres mongo

# Aguardar bancos ficarem saudáveis
echo "[INFO] Aguardando bancos de dados ficarem prontos..."
max_attempts=30
attempt=0

while [ $attempt -lt $max_attempts ]; do
    attempt=$((attempt + 1))
    sleep 2
    
    pg_health=$(docker inspect --format='{{.State.Health.Status}}' sicoop_postgres 2>/dev/null || echo "unknown")
    mongo_health=$(docker inspect --format='{{.State.Health.Status}}' sicoop_mongo 2>/dev/null || echo "unknown")
    
    if [ "$pg_health" = "healthy" ] && [ "$mongo_health" = "healthy" ]; then
        break
    fi
    
    echo "  Tentativa $attempt/$max_attempts - PostgreSQL: $pg_health | MongoDB: $mongo_health"
done

if [ "$pg_health" != "healthy" ] || [ "$mongo_health" != "healthy" ]; then
    echo "[ERRO] Timeout aguardando bancos de dados"
    exit 1
fi

echo "[OK] Bancos de dados prontos!"

echo ""
echo "============================================================"
echo "    PASSO 2: POPULANDO BANCOS COM DADOS SINTÉTICOS"
echo "============================================================"

# Verificar se tabela já existe
table_exists=$(docker exec sicoop_postgres psql -U admin -d sicoop_db -t -c "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = 'associados';" 2>/dev/null | tr -d ' ')

if [ "$table_exists" != "1" ]; then
    echo "[INFO] Criando estrutura do banco (DDL)..."
    docker exec -i sicoop_postgres psql -U admin -d sicoop_db < rdbms_scripts/DDL.sql
    
    echo "[INFO] Gerando 50 associados, 72 contas e 927 movimentações..."
    echo "       (Este processo pode demorar 1-2 minutos...)"
    docker-compose run --rm etl python data_generator/generate_data.py 2>/dev/null
    
    # Verificar se dados foram gerados
    record_count=$(docker exec sicoop_postgres psql -U admin -d sicoop_db -t -c "SELECT COUNT(*) FROM associados;" 2>/dev/null | tr -d ' ')
    echo "[OK] Dados sintéticos gerados: $record_count associados!"
else
    record_count=$(docker exec sicoop_postgres psql -U admin -d sicoop_db -t -c "SELECT COUNT(*) FROM associados;" 2>/dev/null | tr -d ' ')
    echo "[INFO] Dados já existem ($record_count associados). Pulando geração."
fi

echo ""
echo "============================================================"
echo "    PASSO 3: EXECUTANDO PIPELINE ETL (DOCKER)"
echo "============================================================"

echo "[INFO] Construindo imagem do pipeline (primeira execução pode demorar)..."
docker-compose build etl 2>/dev/null

echo "[INFO] Executando pipeline ETL..."
docker-compose --profile etl run --rm etl 2>/dev/null

# Verificar se relatório foi gerado (indicador de sucesso real)
SCRIPT_DIR="$(dirname "$0")"
DELIVERY_PATH="$SCRIPT_DIR/../data_lake/delivery"

if ls "$DELIVERY_PATH"/**/*.csv 1> /dev/null 2>&1 || ls "$DELIVERY_PATH"/*/*.csv 1> /dev/null 2>&1; then
    echo ""
    echo "============================================================"
    echo "    PIPELINE EXECUTADO COM SUCESSO!"
    echo "============================================================"
    echo ""
    echo "Resultados disponíveis em:"
    echo "  - Data Lake: ./data_lake/"
    echo "  - CSV Final: ./data_lake/delivery/"
    echo "  - Relatórios de Qualidade: ./data_lake/quality/"
    echo ""
    echo "Para visualizar o dashboard:"
    echo "  1. Abra o VS Code"
    echo "  2. Abra o arquivo: notebooks/dashboard.ipynb"
    echo "  3. Execute as células sequencialmente"
    echo ""
else
    echo ""
    echo "============================================================"
    echo "    PIPELINE FALHOU!"
    echo "============================================================"
    echo "[ERRO] Verifique os logs acima."
    exit 1
fi
