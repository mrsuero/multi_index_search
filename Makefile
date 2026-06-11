PYTHON ?= python
DOCKER_COMPOSE ?= docker compose

.PHONY: help up down restart logs ps setup-db run-order run-policy run-master run-app health docker-config git-init git-status

help:
	@echo "Available targets:"
	@echo "  make up            Start RabbitMQ and Elasticsearch"
	@echo "  make down          Stop Docker services"
	@echo "  make restart       Restart Docker services"
	@echo "  make logs          Show Docker service logs"
	@echo "  make ps            Show Docker service status"
	@echo "  make setup-db      Seed Elasticsearch with sample data"
	@echo "  make run-order     Run worker_order.py"
	@echo "  make run-policy    Run worker_policy.py"
	@echo "  make run-master    Run master.py with Gemini key from env"
	@echo "  make run-app       Run Streamlit app"
	@echo "  make health        Check master health endpoint"
	@echo "  make docker-config Validate docker-compose.yml"
	@echo "  make git-init      Initialize a local git repo"
	@echo "  make git-status    Show git status"

up:
	$(DOCKER_COMPOSE) -f docker-compose.yml up -d

down:
	$(DOCKER_COMPOSE) -f docker-compose.yml down

restart:
	$(DOCKER_COMPOSE) -f docker-compose.yml down
	$(DOCKER_COMPOSE) -f docker-compose.yml up -d

logs:
	$(DOCKER_COMPOSE) -f docker-compose.yml logs -f --tail=100

ps:
	$(DOCKER_COMPOSE) -f docker-compose.yml ps

setup-db:
	$(PYTHON) setup_db.py

run-order:
	$(PYTHON) worker_order.py

run-policy:
	$(PYTHON) worker_policy.py

run-master:
	$(PYTHON) master.py

run-app:
	streamlit run app.py

health:
	$(PYTHON) -c "import requests; print(requests.get('http://127.0.0.1:8000/health', timeout=10).json())"

docker-config:
	$(DOCKER_COMPOSE) -f docker-compose.yml config

git-init:
	git init

git-status:
	git status --short