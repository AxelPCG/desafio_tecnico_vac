# =============================================================================
# Script de Execução do Pipeline ETL - SiCooperative LTDA
# =============================================================================
# Autor: Axel Patrick Chepanski Gonzaga
# Descrição: Script automatizado para execução do pipeline ETL completo.
#            Inclui verificação de dependências, geração de dados e execução.
# =============================================================================

param(
    [switch]$GenerateData,
    [switch]$SkipDocker,
    [string]$OutputPath = "data_lake"
)

$ErrorActionPreference = "Stop"

# Cores para output
function Write-Info { Write-Host "[INFO] $args" -ForegroundColor Cyan }
function Write-Success { Write-Host "[OK] $args" -ForegroundColor Green }
function Write-Warning { Write-Host "[WARN] $args" -ForegroundColor Yellow }
function Write-Error { Write-Host "[ERROR] $args" -ForegroundColor Red }

Write-Host ""
Write-Host "============================================================" -ForegroundColor Blue
Write-Host "    SICOOP ETL PIPELINE - EXECUÇÃO AUTOMATIZADA" -ForegroundColor Blue
Write-Host "============================================================" -ForegroundColor Blue
Write-Host ""

# =============================================================================
# 1. VERIFICAÇÃO DE DEPENDÊNCIAS
# =============================================================================

Write-Info "Verificando dependências..."

# Verificar Python (detecção automática)
if (Test-Path ".venv\Scripts\python.exe") {
    $pythonPath = ".venv\Scripts\python.exe"
} elseif (Test-Path ".venv\bin\python") {
    $pythonPath = ".venv\bin\python"
} else {
    Write-Error "Ambiente virtual não encontrado! Execute: uv sync"
    exit 1
}
Write-Success "Python encontrado: $pythonPath"

# Verificar Java
try {
    $javaVersion = & java -version 2>&1 | Select-Object -First 1
    Write-Success "Java encontrado: $javaVersion"
} catch {
    Write-Warning "Java não encontrado no PATH. O pipeline tentará configurar automaticamente."
}

# =============================================================================
# 2. VERIFICAÇÃO DO DOCKER (Opcional)
# =============================================================================

if (-not $SkipDocker) {
    Write-Info "Verificando containers Docker..."
    
    $postgresRunning = docker ps --filter "name=sicoop_postgres" --format "{{.Names}}" 2>$null
    $mongoRunning = docker ps --filter "name=sicoop_mongo" --format "{{.Names}}" 2>$null
    
    if (-not $postgresRunning -or -not $mongoRunning) {
        Write-Warning "Containers não estão rodando. Iniciando..."
        docker-compose up -d
        
        Write-Info "Aguardando containers ficarem healthy (30s)..."
        Start-Sleep -Seconds 30
    }
    
    # Verificar novamente
    $postgresRunning = docker ps --filter "name=sicoop_postgres" --format "{{.Names}}" 2>$null
    $mongoRunning = docker ps --filter "name=sicoop_mongo" --format "{{.Names}}" 2>$null
    
    if ($postgresRunning) {
        Write-Success "PostgreSQL rodando: $postgresRunning"
    } else {
        Write-Error "PostgreSQL não está rodando!"
        exit 1
    }
    
    if ($mongoRunning) {
        Write-Success "MongoDB rodando: $mongoRunning"
    } else {
        Write-Error "MongoDB não está rodando!"
        exit 1
    }
}

# =============================================================================
# 3. GERAÇÃO DE DADOS (Opcional)
# =============================================================================

if ($GenerateData) {
    Write-Info "Gerando dados sintéticos..."
    & $pythonPath data_generator/generate_data.py
    
    if ($LASTEXITCODE -ne 0) {
        Write-Error "Falha na geração de dados!"
        exit 1
    }
    Write-Success "Dados gerados com sucesso!"
}

# =============================================================================
# 4. EXECUÇÃO DO PIPELINE ETL
# =============================================================================

Write-Host ""
Write-Host "============================================================" -ForegroundColor Blue
Write-Host "    INICIANDO PIPELINE ETL" -ForegroundColor Blue
Write-Host "============================================================" -ForegroundColor Blue
Write-Host ""

$startTime = Get-Date

# Pipeline não aceita argumentos CLI, usa output_path padrão "data_lake"
& $pythonPath etl/jobs/pipeline.py

$exitCode = $LASTEXITCODE
$endTime = Get-Date
$duration = $endTime - $startTime

Write-Host ""
if ($exitCode -eq 0) {
    Write-Host "============================================================" -ForegroundColor Green
    Write-Host "    PIPELINE CONCLUÍDO COM SUCESSO!" -ForegroundColor Green
    Write-Host "============================================================" -ForegroundColor Green
    Write-Host ""
    Write-Success "Duração total: $($duration.TotalSeconds.ToString('F2')) segundos"
    Write-Success "Output: $OutputPath/"
    Write-Host ""
    Write-Info "Estrutura do Data Lake:"
    Get-ChildItem -Path $OutputPath -Recurse -Directory | ForEach-Object {
        Write-Host "  - $($_.FullName.Replace((Get-Location).Path + '\', ''))"
    }
} else {
    Write-Host "============================================================" -ForegroundColor Red
    Write-Host "    PIPELINE FALHOU!" -ForegroundColor Red
    Write-Host "============================================================" -ForegroundColor Red
    Write-Error "Exit code: $exitCode"
    exit $exitCode
}

Write-Host ""
