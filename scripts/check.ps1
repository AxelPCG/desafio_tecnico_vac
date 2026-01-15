# Script para executar lint e format
# Funciona mesmo sem uv no PATH

$ErrorActionPreference = "Stop"

Write-Host "=== Executando lint e format ===" -ForegroundColor Cyan

# Executa lint
& "$PSScriptRoot\lint.ps1"
if ($LASTEXITCODE -ne 0) {
    exit $LASTEXITCODE
}

# Executa format
& "$PSScriptRoot\format.ps1"
if ($LASTEXITCODE -ne 0) {
    exit $LASTEXITCODE
}

Write-Host "`n=== Tudo concluído com sucesso! ===" -ForegroundColor Green
