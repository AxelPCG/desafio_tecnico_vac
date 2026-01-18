<#
.SYNOPSIS
    Executa o pipeline ETL completo via Docker (RECOMENDADO)
.DESCRIPTION
    Este script inicia os containers, popula os bancos e executa o pipeline.
    Não requer Java, Python ou qualquer dependência instalada no host.
    Apenas Docker é necessário.
.EXAMPLE
    .\scripts\run_docker.ps1
#>

# Desabilitar erro em comandos externos (docker-compose usa stderr para logs)
$ErrorActionPreference = "Continue"

Write-Host ""
Write-Host "============================================================" -ForegroundColor Cyan
Write-Host "    SICOOP ETL PIPELINE - EXECUÇÃO VIA DOCKER" -ForegroundColor Cyan
Write-Host "============================================================" -ForegroundColor Cyan
Write-Host ""
Write-Host "[INFO] Este método não requer Python ou Java instalados." -ForegroundColor Yellow
Write-Host "[INFO] Apenas Docker Desktop é necessário." -ForegroundColor Yellow
Write-Host ""

# Verificar Docker
$dockerVersion = docker --version 2>&1
if ($LASTEXITCODE -ne 0) {
    Write-Host "[ERRO] Docker não encontrado. Instale o Docker Desktop." -ForegroundColor Red
    exit 1
}
Write-Host "[OK] Docker encontrado" -ForegroundColor Green

# Verificar se Docker está rodando
$dockerInfo = docker info 2>&1
if ($LASTEXITCODE -ne 0) {
    Write-Host "[ERRO] Docker não está rodando. Inicie o Docker Desktop." -ForegroundColor Red
    exit 1
}
Write-Host "[OK] Docker está rodando" -ForegroundColor Green

Write-Host ""
Write-Host "============================================================" -ForegroundColor Cyan
Write-Host "    PASSO 1: INICIANDO BANCOS DE DADOS" -ForegroundColor Cyan
Write-Host "============================================================" -ForegroundColor Cyan

# Subir containers dos bancos
Write-Host "[INFO] Iniciando PostgreSQL e MongoDB..." -ForegroundColor Yellow
docker-compose up -d postgres mongo 2>&1 | Out-Null

# Aguardar bancos ficarem saudáveis
Write-Host "[INFO] Aguardando bancos de dados ficarem prontos..." -ForegroundColor Yellow
$maxAttempts = 30
$attempt = 0
$ready = $false

while (-not $ready -and $attempt -lt $maxAttempts) {
    $attempt++
    Start-Sleep -Seconds 2
    
    $pgHealth = (docker inspect --format='{{.State.Health.Status}}' sicoop_postgres 2>&1) -replace '\s',''
    $mongoHealth = (docker inspect --format='{{.State.Health.Status}}' sicoop_mongo 2>&1) -replace '\s',''
    
    if ($pgHealth -eq "healthy" -and $mongoHealth -eq "healthy") {
        $ready = $true
    } else {
        Write-Host "  Tentativa $attempt/$maxAttempts - PostgreSQL: $pgHealth | MongoDB: $mongoHealth" -ForegroundColor Gray
    }
}

if (-not $ready) {
    Write-Host "[ERRO] Timeout aguardando bancos de dados" -ForegroundColor Red
    exit 1
}

Write-Host "[OK] Bancos de dados prontos!" -ForegroundColor Green

Write-Host ""
Write-Host "============================================================" -ForegroundColor Cyan
Write-Host "    PASSO 2: POPULANDO BANCOS COM DADOS SINTÉTICOS" -ForegroundColor Cyan
Write-Host "============================================================" -ForegroundColor Cyan

# Verificar se tabela já existe
$tableExists = docker exec sicoop_postgres psql -U admin -d sicoop_db -t -c "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = 'associados';" 2>&1
$tableExists = ($tableExists -replace '\s','')

if ($tableExists -ne "1") {
    Write-Host "[INFO] Criando estrutura do banco (DDL)..." -ForegroundColor Yellow
    Get-Content rdbms_scripts/DDL.sql | docker exec -i sicoop_postgres psql -U admin -d sicoop_db 2>&1 | Out-Null
    
    Write-Host "[INFO] Gerando 50 associados, 72 contas e 927 movimentações..." -ForegroundColor Yellow
    Write-Host "       (Este processo pode demorar 1-2 minutos...)" -ForegroundColor Gray
    docker-compose run --rm etl python data_generator/generate_data.py 2>&1 | Out-Null
    
    # Verificar se dados foram gerados
    $recordCount = docker exec sicoop_postgres psql -U admin -d sicoop_db -t -c "SELECT COUNT(*) FROM associados;" 2>&1
    $recordCount = ($recordCount -replace '\s','')
    Write-Host "[OK] Dados sintéticos gerados: $recordCount associados!" -ForegroundColor Green
} else {
    $recordCount = docker exec sicoop_postgres psql -U admin -d sicoop_db -t -c "SELECT COUNT(*) FROM associados;" 2>&1
    $recordCount = ($recordCount -replace '\s','')
    Write-Host "[INFO] Dados já existem ($recordCount associados). Pulando geração." -ForegroundColor Yellow
}

Write-Host ""
Write-Host "============================================================" -ForegroundColor Cyan
Write-Host "    PASSO 3: EXECUTANDO PIPELINE ETL (DOCKER)" -ForegroundColor Cyan
Write-Host "============================================================" -ForegroundColor Cyan

Write-Host "[INFO] Construindo imagem do pipeline (primeira execução pode demorar)..." -ForegroundColor Yellow
docker-compose build etl 2>$null

Write-Host "[INFO] Executando pipeline ETL..." -ForegroundColor Yellow
docker-compose --profile etl run --rm etl 2>$null

# Verificar se relatório foi gerado (indicador de sucesso real)
$deliveryPath = Join-Path $PSScriptRoot "..\data_lake\delivery"
$reportFiles = Get-ChildItem -Path $deliveryPath -Filter "*.csv" -Recurse -ErrorAction SilentlyContinue

if ($reportFiles.Count -gt 0) {
    Write-Host ""
    Write-Host "============================================================" -ForegroundColor Green
    Write-Host "    PIPELINE EXECUTADO COM SUCESSO!" -ForegroundColor Green
    Write-Host "============================================================" -ForegroundColor Green
    Write-Host ""
    Write-Host "Resultados disponíveis em:" -ForegroundColor Cyan
    Write-Host "  - Data Lake: ./data_lake/" -ForegroundColor White
    Write-Host "  - CSV Final: ./data_lake/delivery/" -ForegroundColor White
    Write-Host "  - Relatórios de Qualidade: ./data_lake/quality/" -ForegroundColor White
    Write-Host ""
    Write-Host "Para visualizar o dashboard:" -ForegroundColor Cyan
    Write-Host "  1. Abra a IDE" -ForegroundColor White
    Write-Host "  2. Abra o arquivo: notebooks/dashboard.ipynb" -ForegroundColor White
    Write-Host "  3. Execute as células sequencialmente" -ForegroundColor White
    Write-Host ""
} else {
    Write-Host ""
    Write-Host "============================================================" -ForegroundColor Red
    Write-Host "    PIPELINE FALHOU!" -ForegroundColor Red
    Write-Host "============================================================" -ForegroundColor Red
    Write-Host "[ERRO] Verifique os logs acima." -ForegroundColor Red
    exit 1
}
