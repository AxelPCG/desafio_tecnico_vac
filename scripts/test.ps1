# Script para executar testes usando pytest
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

# Verifica se pytest está instalado
& $venvPython -m pytest --version 2>&1 | Out-Null
if ($LASTEXITCODE -ne 0) {
    Write-Host "Erro: pytest não está instalado. Execute 'uv sync' primeiro." -ForegroundColor Red
    exit 1
}

# Executa os testes
Write-Host "Executando testes..." -ForegroundColor Green
Write-Host ""

$testPath = $args[0]
if ($testPath) {
    & $venvPython -m pytest $testPath
} else {
    & $venvPython -m pytest etl/tests
}

if ($LASTEXITCODE -ne 0) {
    Write-Host "`nAlguns testes falharam!" -ForegroundColor Yellow
    exit $LASTEXITCODE
}

Write-Host "`nTodos os testes passaram!" -ForegroundColor Green
