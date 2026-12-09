PYTHON ?= python3.12

.PHONY: install lint test up down integration migrate delivery-up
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

delivery-up:
	ENVIRONMENT=development DEVELOPMENT_ENDPOINT_HOSTS='["127.0.0.1"]' \
	DELIVERY_DEMO_MODE=true DELIVERY_DEMO_URLS='["http://127.0.0.1:9081/webhook","http://127.0.0.1:9081/failure","http://127.0.0.1:9081/redirect","http://127.0.0.1:9081/slow","http://127.0.0.1:9081/lost-response","http://127.0.0.1:9081/sequence/transient","http://127.0.0.1:9081/sequence/limited","http://127.0.0.1:9081/sequence/permanent","http://127.0.0.1:9081/sequence/exhaust","http://127.0.0.1:9081/sequence/repair","http://127.0.0.1:9081/sequence/timeout","http://127.0.0.1:9081/sequence/outage"]' \
	docker compose --profile delivery up --build --wait

down:
	docker compose --profile delivery --profile test down

integration:
	docker compose run --build --rm integration
