PY ?= .venv/bin/python

-include .env
export

.PHONY: venv venv-databricks recon-databricks up down mcp-token mcp-up mcp-down mcp-logs tenants keys generate load replay recon recon-hard recon-snowflake parity parity-mcp test test-integration test-live test-snowflake eval-estimate eval-report kb-index kb-eval eval-suite-estimate eval-suite-report airflow-up airflow-down airflow-test airflow-backfill airflow-report

venv:
	python3 -m venv .venv
	.venv/bin/pip install -q --upgrade pip
	.venv/bin/pip install -q -e '.[dev]'

up:
	docker compose up -d
	docker compose wait kafka-init

down:
	docker compose down -v

MCP_SERVICE ?= mcp
# The MCP server in its own container (Slice 10). Needs MCP_AUTH_TOKEN and SNOWFLAKE_* in .env.
venv-databricks:  # dbt-databricks in its own venv: its pins clash with this repo's dbt-core and pydantic
	python3 -m venv .venv-dbt-databricks
	.venv-dbt-databricks/bin/pip install -q "dbt-databricks~=1.12.0"

# A client on Databricks (Slice 12): run with TENANT_ID=brightwell WAREHOUSE_ENGINE=databricks in the env
# (eval "$$(python -m recon.tenancy env brightwell)"). Each loads only the loader's secret file.
# Landing (export, upload, load) is NOT a make target on purpose: make reads .env, whose SEED and DUCKDB_PATH
# would override the client's. Run python -m recon.landing export|upload|load in a shell with the client's env.
recon-databricks:
	$(PY) -c "from datetime import date; from pathlib import Path; from recon.tenancy import load_secret_file; import os; \
	load_secret_file(os.environ['TENANT_ID'], 'loader'); from recon.parity import dbt_build, dbt_summary; \
	print(dbt_summary(dbt_build('databricks', date.fromisoformat('$(AS_OF)'), Path('data/databricks_dbt'))))"

keys:        # a client's two key pairs (loader, agent): make keys TENANT=brightwell. Never overwrites.
	@test -n "$(TENANT)" || { echo "usage: make keys TENANT=<id>"; exit 1; }
	@d=$$($(PY) -c "from recon.tenancy import load_tenants; print(load_tenants()['$(TENANT)'].secrets_dir)"); \
	mkdir -p $$d; for u in loader agent; do \
		if [ -f $$d/recon_$${u}_rsa_key.p8 ]; then echo "$$d/recon_$${u}_rsa_key.p8 exists, kept"; continue; fi; \
		openssl genrsa 2048 2>/dev/null | openssl pkcs8 -topk8 -nocrypt -out $$d/recon_$${u}_rsa_key.p8 && \
		openssl rsa -in $$d/recon_$${u}_rsa_key.p8 -pubout -out $$d/recon_$${u}_rsa_key.pub 2>/dev/null && \
		chmod 600 $$d/recon_$${u}_rsa_key.p8 && echo "wrote $$d/recon_$${u}_rsa_key.p8 and .pub"; done

tenants:     # every client, and proof that no two share data, identities, keys, topics or ports (Slice 11)
	$(PY) -m recon.tenancy list && $(PY) -m recon.tenancy check

mcp-token:   # prints a fresh token; paste it into .env as MCP_AUTH_TOKEN=...
	@$(PY) -c "import secrets; print(secrets.token_urlsafe(48))"

mcp-up:      # Tallyline's server; `make mcp-up MCP_SERVICE=mcp-brightwell` for Brightwell's
	docker compose --profile mcp up -d --build $(MCP_SERVICE)

mcp-down:
	docker compose --profile mcp stop $(MCP_SERVICE)

mcp-logs:    # the server's own access log: one JSON line per tool call
	docker compose --profile mcp exec $(MCP_SERVICE) cat /var/log/recon_mcp/mcp_access.jsonl

generate:
	$(PY) -m recon.generator

load:
	$(PY) -m recon.loader

replay:
	$(PY) -m recon.loader --from-beginning

AS_OF ?= 2026-10-15
recon:
	.venv/bin/dbt build --project-dir dbt --profiles-dir dbt --vars "{as_of: '$(AS_OF)'}"

# The harder cases (python -m recon.generator --scenario hard|multi first), each in its own folder.
SCENARIO ?= hard
recon-hard:
	DUCKDB_PATH=data/$(SCENARIO)/warehouse.duckdb .venv/bin/dbt build --project-dir dbt --profiles-dir dbt \
		--target-path ../data/$(SCENARIO)/target --log-path ../data/$(SCENARIO)/logs --vars "{as_of: '$(AS_OF)'}"

# Snowflake (project-scale trial). Load with: WAREHOUSE_ENGINE=snowflake make load
recon-snowflake:
	.venv/bin/dbt build --project-dir dbt --profiles-dir dbt --target snowflake --vars "{as_of: '$(AS_OF)'}"

# The whole pipeline on both engines from fresh Kafka topics, then compare. Needs `make up`.
parity:
	$(PY) -m recon.parity

parity-mcp:   # in-process vs MCP tool backend: tool outputs and the full diagnose --all flow, no API calls
	$(PY) -m recon.mcp_parity

test:
	$(PY) -m pytest

test-integration:
	$(PY) -m pytest -m integration

test-live:
	$(PY) -m pytest -m live -s

test-snowflake:
	$(PY) -m pytest -m snowflake tests/snowflake

eval-estimate:
	$(PY) -m recon.evals estimate

eval-report:
	$(PY) -m recon.evals report

# Retrieval (Slice 13): the local knowledge index (downloads all-MiniLM-L6-v2 once into data/models), and its eval.
kb-index:
	$(PY) -m recon.knowledge build

kb-eval:
	$(PY) -m recon.knowledge eval

# The repeated-run suite: 45 cases x RUNS, one arm per KNOWLEDGE value. Estimate first; running costs money.
RUNS ?= 5
KNOWLEDGE ?= off
eval-suite-estimate:
	$(PY) -m recon.evals suite --model claude-sonnet-5-5 --runs $(RUNS) --knowledge $(KNOWLEDGE) --budget 8 --estimate

eval-suite-report:
	$(PY) -m recon.evals suite-report

# Airflow (Slice 6, Astro CLI, project-scale). Needs `make up` first: the scheduler joins Kafka's network.
airflow-up:  # Tallyline's loader key must exist first, or Docker would create a folder in its place
	@test -f secrets/recon_loader_rsa_key.p8 || { echo "missing secrets/recon_loader_rsa_key.p8"; exit 1; }
	@test -f secrets/brightwell/databricks_loader.env || echo "note: no Brightwell loader secret yet; its DAGs will fail until it exists"
	$(PY) -m recon.tenancy airflow-clients
	cd airflow && astro dev start --no-browser

airflow-down:
	cd airflow && astro dev stop

airflow-test:
	cd airflow && astro dev pytest tests/dags

FROM ?= 2026-10-15
TO ?= 2026-10-20
# One run at a time: the marts hold one as-of date. Re-running a date is safe.
DAG ?= recon_daily
airflow-backfill:  # DAG=recon_daily_brightwell for Brightwell
	cd airflow && astro dev run backfill create --dag-id $(DAG) --from-date $(FROM) --to-date $(TO) \
		--max-active-runs 1 --reprocess-behavior completed

# What each recon_daily run recorded on Snowflake (pending, closed windows, backlog), per as-of date.
airflow-report:
	$(PY) -m recon.orchestration report --from $(FROM) --to $(TO)
