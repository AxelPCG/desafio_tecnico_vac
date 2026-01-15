.PHONY: help lint format check install sync test

help:
	@echo "Comandos disponíveis:"
	@echo "  make install  - Instala dependências (requer uv)"
	@echo "  make sync     - Sincroniza dependências (requer uv)"
	@echo "  make lint     - Executa ruff check"
	@echo "  make format   - Formata código com ruff"
	@echo "  make check    - Executa lint e format"
	@echo "  make test     - Executa testes com pytest"

install:
	uv sync

sync:
	uv sync

lint:
	.venv\Scripts\python.exe -m ruff check . --fix

format:
	.venv\Scripts\python.exe -m ruff format .

check: lint format
	@echo "Lint e format concluídos!"

test:
	.venv\Scripts\python.exe -m pytest etl/tests
