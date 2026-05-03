# Makefile — commandes courantes du projet

.PHONY: help up down build test lint docs generate-data dbt-run dbt-test quality

help:
	@echo "DataFlow — Commandes disponibles :"
	@echo "  make up            — Démarrer toute la stack Docker"
	@echo "  make down          — Arrêter la stack"
	@echo "  make build         — Rebuild les images Docker"
	@echo "  make test          — Lancer tous les tests"
	@echo "  make lint          — Linting Python + SQL"
	@echo "  make docs          — Générer la documentation dbt"
	@echo "  make generate-data — Générer les données de seed fictives"
	@echo "  make dbt-run       — Exécuter tous les modèles dbt"
	@echo "  make dbt-test      — Tester tous les modèles dbt"
	@echo "  make quality       — Lancer Great Expectations"

up:
	docker-compose -f infrastructure/docker-compose.yml up -d
	@echo "✅ Stack démarrée. Airflow : http://localhost:8080 | Metabase : http://localhost:3000"

down:
	docker-compose -f infrastructure/docker-compose.yml down

build:
	docker-compose -f infrastructure/docker-compose.yml build

test:
	pytest tests/ -v --tb=short --cov=ingestion --cov=spark --cov-report=term-missing

lint:
	black ingestion/ spark/ airflow/
	flake8 ingestion/ spark/ airflow/
	cd dbt && sqlfluff lint models/

docs:
	cd dbt && dbt docs generate && dbt docs serve --port 8085

generate-data:
	python scripts/data_generation/generate_all.py --days 30 --scale medium

dbt-run:
	cd dbt && dbt run

dbt-test:
	cd dbt && dbt test

quality:
	python -m great_expectations checkpoint run daily_quality_checkpoint
