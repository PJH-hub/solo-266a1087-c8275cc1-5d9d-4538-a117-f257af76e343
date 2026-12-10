.PHONY: help up build down logs samples test run-local clean

PYTHON ?= python3
PORT ?= 8080
DATA_DIR ?= ./.data

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | \
	  awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'

up: ## Build and start the service with Docker Compose (detached)
	docker compose up --build -d
	@echo "API: http://localhost:$${HOST_PORT:-8080}  (health: /healthz; override: HOST_PORT=18080 make up)"

build: ## Build the Docker image
	docker compose build

down: ## Stop and remove containers (named volume data is kept)
	docker compose down

logs: ## Follow service logs
	docker compose logs -f bson-archive

samples: ## (Re)generate nested + malformed BSON samples
	$(PYTHON) -I tools/make_samples.py

test: samples ## Run the full standard-library end-to-end self-test
	$(PYTHON) -I tools/selftest.py

run-local: ## Run the service directly with the system Python (no Docker)
	DATA_DIR=$(DATA_DIR) LISTEN_PORTS=$(PORT) $(PYTHON) -m bsonarchive.server

clean: ## Remove local data and Python caches
	rm -rf $(DATA_DIR)
	find . -type d -name __pycache__ -prune -exec rm -rf {} +
