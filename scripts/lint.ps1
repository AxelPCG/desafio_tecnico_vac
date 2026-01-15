# Script para executar lint usando o Python do venv
# Funciona mesmo sem uv no PATH

$ErrorActionPreference = "Stop"

# Detectar caminho do Python automaticamente
if (Test-Path ".venv\Scripts\python.exe") {
    $venvPython = ".venv\Scripts\python.exe"
} elseif (Test-Path ".venv\bin\python") {
    $venvPython = ".venv\bin\python"
} else {
    Write-Host "Erro: Ambiente virtual não encontrado. Execute 'uv sync' primeiro." -ForegroundColor Red
    exit 1
}

Write-Host "Executando ruff check..." -ForegroundColor Green
& $venvPython -m ruff check . --fix

if ($LASTEXITCODE -ne 0) {
    Write-Host "Lint encontrou problemas!" -ForegroundColor Yellow
    exit $LASTEXITCODE
}

Write-Host "Lint concluído com sucesso!" -ForegroundColor Green
