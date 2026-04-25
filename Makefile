.PHONY: help setup install test lint format clean docker-up docker-down run-producer run-consumer verify

help:
	@echo "UAE Real Estate Data Pipeline - Available commands:"
	@echo ""
	@echo "  make setup              Setup Python virtual environment"
	@echo "  make install            Install dependencies"
	@echo "  make lint               Run linting checks"
	@echo "  make format             Format code with black"
	@echo "  make test               Run tests"
	@echo "  make clean              Clean up generated files"
	@echo "  make docker-up          Start Docker containers"
	@echo "  make docker-down        Stop Docker containers"
	@echo "  make run-producer       Run Kafka producer"
	@echo "  make run-consumer       Run Kafka consumer"
	@echo "  make verify             Verify pipeline setup"

setup:
	python3 -m venv .venv
	. .venv/bin/activate && pip install --upgrade pip

install:
	. .venv/bin/activate && pip install -r requiremenets.txt

lint:
	. .venv/bin/activate && python -m flake8 app/ --max-line-length=88

format:
	. .venv/bin/activate && python -m black app/

test:
	. .venv/bin/activate && python -m pytest tests/ -v

clean:
	find . -type d -name __pycache__ -exec rm -r {} +
	find . -type f -name "*.pyc" -delete
	find . -type d -name .pytest_cache -exec rm -r {} +
	find . -type d -name .coverage -exec rm -r {} +

docker-up:
	docker compose up -d
	@echo "Waiting for Kafka to be healthy..."
	@sleep 20
	docker compose ps

docker-down:
	docker compose down

docker-clean:
	docker compose down -v

run-producer:
	. .venv/bin/activate && python app/producer.py --file data/raw/transactions.csv

run-consumer:
	. .venv/bin/activate && python app/consumer.py

verify:
	. .venv/bin/activate && python app/verify.py
