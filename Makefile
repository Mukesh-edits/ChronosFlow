.PHONY: up down test lint benchmark local
up:
	docker compose up --build
down:
	docker compose down
test:
	python -m pytest
lint:
	ruff check .
	ruff format --check .
benchmark:
	python benchmarks/load_test.py --jobs 1000 --concurrency 1000
local:
	python scripts/local.py
