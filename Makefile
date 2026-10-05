export DATABASE_URL ?= postgresql://app:app-dev-only@127.0.0.1:55108/app
PY = ./venv/bin/python
BASE = http://127.0.0.1:8108

bootstrap:      ## local virtualenv + database container
	python3 -m venv venv && ./venv/bin/pip install -q -r requirements-dev.txt
	docker compose up -d db
seed:           ## migrate and load the synthetic world (no-op if already seeded)
	$(PY) -m dr.seed --if-empty
dev:            ## API with reload on :8108, jobs run by a local worker
	($(PY) -m core.jobs dr.api &) && $(PY) -m uvicorn dr.api:app --reload --port 8108
test:
	$(PY) -m pytest --cov=dr --cov=core --cov-report=term-missing
demo:           ## the full stack in Docker, then the seven-step scenario against it
	docker compose up --build -d --wait && $(PY) -m core.scenario $(BASE)
load-test:      ## run `make demo` first
	$(PY) -m core.loadtest $(BASE) acme-viewer-demo 32 10 "GET /v1/incidents?status=resolved" "GET /v1/anomalies?status=resolved" "GET /v1/slo" "GET /v1/assets?name=dash.executive_revenue"
reset:          ## drop all data (volume included)
	docker compose down -v
.PHONY: bootstrap seed dev test demo load-test reset
