"""Runs against Brightwell's Databricks workspace (Free Edition). Opt in: `pytest -m databricks tests/live_databricks`.

Needs tenants/brightwell.yml filled in (host, HTTP path, both application IDs) and both secret files in
secrets/brightwell/. Run after `python -m recon.landing load` and `make recon-databricks`, so the tables exist.
Read-only except the write probes, which must fail.
"""

from __future__ import annotations

import os

import pytest
from dotenv import load_dotenv

from recon.config import load_settings
from recon.tenancy import ROOT, load_secret_file, load_tenants

pytestmark = pytest.mark.databricks


@pytest.fixture(scope="session")
def settings():
    load_dotenv(ROOT / ".env")
    tenant = load_tenants()["brightwell"]
    for key, value in tenant.env().items():
        os.environ[key] = value
    os.environ["WAREHOUSE_ENGINE"] = "databricks"
    for role in ("loader", "agent"):
        load_secret_file("brightwell", role)
    s = load_settings()
    dbx = s.databricks
    missing = [n for n, v in (("host", dbx.host), ("http_path", dbx.http_path), ("loader id", dbx.loader.client_id),
                              ("agent id", dbx.agent.client_id), ("loader secret", dbx.loader.client_secret),
                              ("agent secret", dbx.agent.client_secret)) if not v]
    if missing:
        pytest.skip(f"Brightwell's Databricks settings are incomplete: {', '.join(missing)}")
    return s


@pytest.fixture(scope="session")
def agent(settings):
    from recon.warehouse.databricks_client import DatabricksClient

    wh = DatabricksClient(settings.databricks, settings.databricks.agent)
    yield wh
    wh.close()
