PYTHON ?= python3.12

.PHONY: install lint test up down integration migrate
install:
	cd backend && $(PYTHON) -m pip install -e '.[dev]'

lint:
	$(PYTHON) -m ruff check --config backend/pyproject.toml backend scripts
	$(PYTHON) -m ruff format --check --config backend/pyproject.toml backend scripts

test:
	cd backend && $(PYTHON) -m pytest -m 'not integration'

migrate:
	docker compose run --build --rm migrate

up:
	docker compose up --build --wait

down:
	docker compose down

integration:
	docker compose run --build --rm integration
