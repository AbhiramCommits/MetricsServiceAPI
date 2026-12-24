.PHONY: up airflow down shop load test lint
export PYTHONPATH := .
PY ?= .venv/bin/python

up: ## both databases and the API
	docker compose up -d --build --wait
airflow: ## the same plus Airflow on http://localhost:8080
	docker compose --profile airflow up -d --build
down: ## stop everything and delete its data
	docker compose --profile airflow down -v
shop: ## write real orders into the shop, five a second
	$(PY) scripts/shop.py --per-second 5
load: ## bring the warehouse up to date by hand
	$(PY) scripts/run_load.py
test:
	$(PY) -m pytest --cov=metrics_service
lint:
	$(PY) -m ruff check . && $(PY) -m ruff format --check . && $(PY) -m mypy metrics_service
