PYTHON ?= python3.12

.PHONY: install lint test up down integration
install:
	cd backend && $(PYTHON) -m pip install -e '.[dev]'

lint:
	cd backend && $(PYTHON) -m ruff check .
	cd backend && $(PYTHON) -m ruff format --check .

test:
	cd backend && $(PYTHON) -m pytest -m 'not integration'

up:
	docker compose up --build --wait

down:
	docker compose down

integration:
	docker compose run --build --rm integration
