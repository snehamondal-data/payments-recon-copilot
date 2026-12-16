"""The Astro project's safety properties, checked from the host (no Docker needed)."""

import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
AIRFLOW = ROOT / "airflow"


def test_the_image_never_receives_keys_or_repo_code():
    dockerfile = (AIRFLOW / "Dockerfile").read_text()
    assert not re.search(r"^\s*(COPY|ADD)\b", dockerfile, flags=re.M | re.I)
    ignored = (AIRFLOW / ".dockerignore").read_text().split()
    assert {"secrets/", "*.p8", ".env"} <= set(ignored)


def test_the_scheduler_gets_only_the_loader_key():
    override = (AIRFLOW / "docker-compose.override.yml").read_text()
    assert "../secrets/recon_loader_rsa_key.p8:/opt/recon/secrets/recon_loader_rsa_key.p8:ro" in override
    assert override.count("../secrets") == 2 and override.count("env_file") == 1  # one loader credential per client
    # Brightwell is on Databricks (Slice 12): its loader's OAuth secret file, never its agent's.
    assert "path: ../secrets/brightwell/databricks_loader.env" in override and "databricks_agent" not in override
    assert "recon_agent_rsa_key" not in override and "../secrets:" not in override  # not the folder
    assert "MCP_URL: http://recon-mcp:8765/mcp" in override
    assert "KAFKA_BOOTSTRAP: kafka:19092" in override  # the broker's internal listener


def test_the_mcp_container_gets_only_the_agent_key():
    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text())["services"]["mcp"]
    assert compose["profiles"] == ["mcp"]
    assert compose["volumes"][0] == "./secrets/recon_agent_rsa_key.p8:/run/keys/recon_agent_rsa_key.p8:ro"
    assert not [v for v in compose["volumes"] if "loader" in v or v.startswith("./secrets:")]
    assert "env_file" not in compose  # no .env: no Anthropic key, no loader settings
    assert not [k for k in compose["environment"] if "LOADER" in k and k != "SNOWFLAKE_LOADER_KEY_PATH"]
    assert compose["cap_drop"] == ["ALL"]
    dockerfile = (ROOT / "docker" / "mcp.Dockerfile").read_text()
    assert "USER recon" in dockerfile and "COPY src " in dockerfile
    assert not re.search(r"^\s*(COPY|ADD)\b.*(secrets|\.p8|\.env)", dockerfile, flags=re.M)
    assert {"secrets/", "*.p8", ".env"} <= set((ROOT / ".dockerignore").read_text().split())


def test_the_mcp_image_pins_the_same_sdk_as_the_repo():
    pin = re.search(r'"(mcp==[\d.]+)"', (ROOT / "pyproject.toml").read_text()).group(1)
    assert f'"{pin}"' in (ROOT / "docker" / "mcp.Dockerfile").read_text()


def test_nightly_evals_never_use_the_mcp_container():
    assert '"MCP_URL": ""' in (AIRFLOW / "dags" / "recon_nightly_evals.py").read_text()


def test_ground_truth_is_not_mounted():
    override = (AIRFLOW / "docker-compose.override.yml").read_text()
    assert "../data/ref:" in override and "../data:" not in override and "ground_truth" not in override


def test_nightly_evals_are_paused_and_the_daily_dag_has_no_copilot():
    assert "is_paused_upon_creation=True" in (AIRFLOW / "dags" / "recon_nightly_evals.py").read_text()
    daily = (AIRFLOW / "dags" / "recon_daily.py").read_text().split('"""', 2)[2]
    assert "recon.copilot" not in daily


def test_the_snowflake_write_pool_has_one_slot_and_settings_hold_no_credentials():
    settings = (AIRFLOW / "airflow_settings.yaml").read_text()
    assert "pool_name: recon_snowflake_writes\n      pool_slot: 1" in settings
    assert not re.search(r"conn_(password|extra|login):[ \t]*\S", settings)


def test_the_image_pins_the_same_mcp_sdk_as_the_repo():
    pin = re.search(r'"(mcp==[\d.]+)"', (AIRFLOW.parent / "pyproject.toml").read_text()).group(1)
    assert pin in (AIRFLOW / "requirements.txt").read_text().split()


def test_triage_only_proposes_and_defaults_to_the_scripted_model():
    dag = (AIRFLOW / "dags" / "recon_triage.py").read_text()
    code = dag.split('"""', 2)[2]
    assert "schedule=[snapshot]" in code and 'Asset(client["snapshot_asset"])' in code
    assert not any(word in code for word in ("approve", "resolve", "reject"))
    assert 'outlets=[snapshot]' in (AIRFLOW / "dags" / "recon_daily.py").read_text()


def test_each_clients_mcp_container_gets_only_its_own_agent_credential():
    services = yaml.safe_load((ROOT / "docker-compose.yml").read_text())["services"]
    tally, bright = services["mcp"], services["mcp-brightwell"]
    # Tallyline on Snowflake: only its agent key file.
    assert [v for v in tally["volumes"] if ".p8" in v] == [
        "./secrets/recon_agent_rsa_key.p8:/run/keys/recon_agent_rsa_key.p8:ro"]
    # Brightwell on Databricks: no key file at all, only its agent's OAuth secret file, optional.
    assert not [v for v in bright["volumes"] if "secrets" in v]
    assert bright["env_file"] == [{"path": "./secrets/brightwell/databricks_agent.env", "required": False}]
    assert "env_file" not in tally  # Tallyline's server never reads .env
    assert tally["environment"]["TENANT_ID"] == "tallyline" and bright["environment"]["TENANT_ID"] == "brightwell"
    assert bright["environment"]["WAREHOUSE_ENGINE"] == "databricks"
    assert tally["environment"]["MCP_AUTH_TOKEN"] != bright["environment"]["MCP_AUTH_TOKEN"]
    assert "COPY tenants /opt/recon/tenants" in (ROOT / "docker" / "mcp.Dockerfile").read_text()


def test_the_airflow_client_list_is_in_sync_with_tenants():
    """include/clients.json is generated (python -m recon.tenancy airflow-clients); it must match tenants/."""
    import json

    from recon.tenancy import airflow_clients, load_tenants

    assert json.loads((AIRFLOW / "include" / "clients.json").read_text()) == airflow_clients(load_tenants())


def test_the_airflow_client_list_holds_no_secrets():
    text = (AIRFLOW / "include" / "clients.json").read_text()
    assert "PRIVATE KEY" not in text and "agent_rsa_key" not in text and "SECRET" not in text
    assert all(token.isupper() for token in re.findall(r'"mcp_token_env": "([^"]+)"', text))  # a variable name only


def test_each_client_runs_on_its_own_platform_in_airflow():
    import json

    clients = {c["tenant_id"]: c for c in json.loads((AIRFLOW / "include" / "clients.json").read_text())}
    assert clients["tallyline"]["engine"] == "snowflake" and clients["tallyline"]["ingest"] == "kafka"
    assert clients["brightwell"]["engine"] == "databricks" and clients["brightwell"]["ingest"] == "files"
    assert "DBT_DATABRICKS_BIN" in (AIRFLOW / "Dockerfile").read_text()
