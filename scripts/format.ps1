# Script para formatar código usando o Python do venv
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

Write-Host "Formatando código com ruff..." -ForegroundColor Green
& $venvPython -m ruff format .

if ($LASTEXITCODE -ne 0) {
    Write-Host "Erro ao formatar código!" -ForegroundColor Red
    exit $LASTEXITCODE
}

Write-Host "Formatação concluída com sucesso!" -ForegroundColor Green
