"""Two clients (Slice 11): Tallyline (seed 42, on Snowflake) and Brightwell (seed 7, on Databricks since Slice 12),
and the walls between them.

Each client has its own warehouse, stamped with its id by the loader. The agent for one client reaches data
only through its own MCP server, which refuses to open a warehouse stamped for anyone else.
"""

import re
from pathlib import Path

import pytest
from fakes import FakeModelClient, call, submit

from helpers import build_recon_warehouse
from recon.config import load_settings
from recon.copilot.agent import AgentConfig, Copilot
from recon.copilot.backend import InProcessBackend
from recon.copilot.prompts import system_prompt
from recon.copilot.tools import ReadOnlyWarehouse
from recon.generator import build_scenario
from recon.mcp_server import RefuseToStart, check_agent_identity, open_agent_warehouse
from recon.tenancy import (
    ROOT,
    Tenant,
    TenantMismatch,
    ensure_tenant,
    load_tenants,
    snowflake_sql,
    wall_problems,
)
from recon.warehouse import DuckDBClient


@pytest.fixture(scope="session")
def tenants():
    return load_tenants()


@pytest.fixture(scope="session")
def acme():
    """A made-up second Snowflake client, for the Snowflake-only walls (Brightwell is on Databricks)."""
    return Tenant(tenant_id="acme", display_name="Acme", seed=3, topic_prefix="acme.", data_dir="tenant_data/acme",
                  mcp_port=8799, platform="snowflake", snowflake_database="RECON_ACME")


@pytest.fixture(scope="session")
def brightwell_db(tenants, tmp_path_factory):
    """Brightwell's own warehouse: its own seed, stamped for Brightwell by the same load path."""
    t = tenants["brightwell"]
    warehouse, ground_truth, _ = build_recon_warehouse(build_scenario(t.seed), tmp_path_factory.mktemp("brightwell"),
                                                       tenant_id=t.tenant_id)
    return warehouse, ground_truth


def agent_settings(tenant: Tenant, warehouse: Path, ground_truth: Path, tmp_path: Path):
    return load_settings(tenant.env() | {"DUCKDB_PATH": str(warehouse), "GROUND_TRUTH_PATH": str(ground_truth),
                                         "COPILOT_DB_PATH": str(tmp_path / "copilot.duckdb"),
                                         "MCP_ACCESS_LOG": str(tmp_path / "mcp_access.jsonl")})


# --- the configs: onboarding is one file, and no two clients share anything -----------------------------

def test_two_clients_and_no_shared_walls(tenants):
    assert set(tenants) == {"tallyline", "brightwell"}
    assert wall_problems(tenants) == []


def test_the_wall_check_catches_sharing(tenants):
    t = tenants["tallyline"]
    copycat = Tenant(**(tenants["brightwell"].model_dump() | {"platform": "snowflake", "databricks_catalog": None,
                                                              "snowflake_database": t.snowflake_database,
                                                              "mcp_port": t.mcp_port}))
    problems = wall_problems({"tallyline": t, "brightwell": copycat})
    assert any("snowflake_database" in p for p in problems) and any("mcp_port" in p for p in problems)
    b = tenants["brightwell"].model_dump()
    same_sp = Tenant(**(b | {"databricks_loader_client_id": "11111111", "databricks_agent_client_id": "11111111"}))
    assert any("same service principal" in p for p in wall_problems({"brightwell": same_sp}))
    nested = Tenant(**(tenants["brightwell"].model_dump() | {"data_dir": "data/brightwell"}))
    assert any("inside tallyline" in p for p in wall_problems({"tallyline": t, "brightwell": nested}))


def test_brightwell_gets_its_own_everything(tenants):
    env = tenants["brightwell"].env()
    data = tenants["brightwell"].data_dir
    for key in ("DUCKDB_PATH", "GROUND_TRUTH_PATH", "COPILOT_DB_PATH", "MCP_ACCESS_LOG", "FX_RATES_PATH"):
        assert env[key].startswith(f"{data}/")
    assert env["DATABRICKS_CATALOG"] == "recon_brightwell" and env["TOPIC_PREFIX"] == "brightwell."
    assert not [k for k in env if k.startswith("SNOWFLAKE_")]  # on Databricks: no Snowflake identity at all
    assert not [k for k in env if "SECRET" in k]  # secrets never come from the config, only its own files
    from recon.tenancy import secret_file

    for role in ("loader", "agent"):
        assert secret_file(tenants["brightwell"], role).relative_to(ROOT).parts[:2] == ("secrets", "brightwell")


def test_the_first_client_keeps_its_original_settings(tenants):
    """Tallyline's env is exactly the defaults, so nothing that ran before Slice 11 changes."""
    defaults = load_settings({})
    tallyline = load_settings(tenants["tallyline"].env())
    assert tallyline == defaults


# --- the stamp in each warehouse ------------------------------------------------------------------------

def test_the_loader_stamps_a_new_warehouse_and_refuses_another_clients(tmp_path):
    wh = DuckDBClient(tmp_path / "w.duckdb")
    try:
        wh.execute("CREATE SCHEMA ref")
        ensure_tenant(wh, "brightwell")
        ensure_tenant(wh, "brightwell")  # idempotent
        assert wh.execute("SELECT tenant_id FROM ref.tenant") == [("brightwell",)]
        with pytest.raises(TenantMismatch, match="belongs to brightwell, not tallyline"):
            ensure_tenant(wh, "tallyline")
    finally:
        wh.close()


def test_brightwells_server_refuses_tallylines_warehouse(tenants, recon_db, tmp_path):
    settings = agent_settings(tenants["brightwell"], recon_db[0], recon_db[1], tmp_path)
    with pytest.raises(RefuseToStart, match="belongs to tallyline, not brightwell"):
        open_agent_warehouse(settings)


def test_tallylines_server_refuses_brightwells_warehouse(tenants, brightwell_db, tmp_path):
    settings = agent_settings(tenants["tallyline"], brightwell_db[0], brightwell_db[1], tmp_path)
    with pytest.raises(RefuseToStart, match="belongs to brightwell, not tallyline"):
        open_agent_warehouse(settings)


def test_an_unstamped_warehouse_is_refused(tenants, tmp_path):
    wh = DuckDBClient(tmp_path / "unstamped.duckdb")
    wh.execute("CREATE SCHEMA ref")
    wh.close()
    settings = agent_settings(tenants["tallyline"], tmp_path / "unstamped.duckdb", tmp_path / "gt.duckdb", tmp_path)
    with pytest.raises(RefuseToStart, match="not stamped"):
        open_agent_warehouse(settings)


def test_each_snowflake_server_runs_only_as_its_own_clients_agent_role(acme):
    sf = {"WAREHOUSE_ENGINE": "snowflake", "SNOWFLAKE_ACCOUNT": "example"}
    check_agent_identity(load_settings(acme.env() | sf))
    stolen = acme.env() | sf | {"SNOWFLAKE_AGENT_ROLE": "RECON_AGENT_ROLE", "SNOWFLAKE_AGENT_USER": "RECON_AGENT"}
    with pytest.raises(RefuseToStart, match="only runs as RECON_ACME_AGENT_ROLE"):
        check_agent_identity(load_settings(stolen))


# --- the agent: one client's tools never return another client's records -----------------------------

def test_the_two_queues_share_no_records(recon_db, brightwell_db):
    tally, bright = ReadOnlyWarehouse(recon_db[0]), ReadOnlyWarehouse(brightwell_db[0])
    try:
        t_ids = {r["exception_id"] for r in tally.queue()}
        b_ids = {r["exception_id"] for r in bright.queue()}
    finally:
        tally.close()
        bright.close()
    assert t_ids and b_ids and not t_ids & b_ids


def test_brightwells_agent_cannot_fetch_a_tallyline_record(tenants, recon_db, brightwell_db, tmp_path):
    tally = ReadOnlyWarehouse(recon_db[0])
    tally_exception = tally.queue()[0]["exception_id"]
    tally.close()
    settings = agent_settings(tenants["brightwell"], brightwell_db[0], brightwell_db[1], tmp_path)
    warehouse = open_agent_warehouse(settings)
    try:
        backend = InProcessBackend(warehouse)
        result = backend.call_tool("get_exception", {"exception_id": tally_exception})
        assert result.records == [] or result.error is not None
        own = warehouse.queue()[0]["exception_id"]
        assert backend.call_tool("get_exception", {"exception_id": own}).records[0]["record_id"] == own
    finally:
        warehouse.close()


def test_the_agent_is_told_which_client_it_works_for(tenants, brightwell_db, tmp_path):
    settings = agent_settings(tenants["brightwell"], brightwell_db[0], brightwell_db[1], tmp_path)
    warehouse = open_agent_warehouse(settings)
    try:
        own = warehouse.queue()[0]["exception_id"]
        model = FakeModelClient([call("get_exception", exception_id=own),
                                 submit(root_cause="ambiguous", evidence=[own], proposed_action="escalate_to_human",
                                        confidence=0.5, needs_human_escalation=True, rationale="Test.")])
        Copilot(model, None, AgentConfig(company=settings.tenant_name),
                backend=InProcessBackend(warehouse)).diagnose(own)
    finally:
        warehouse.close()
    assert "copilot for Brightwell," in model.requests[0]["system"]
    assert "Tallyline" not in model.requests[0]["system"]


def test_tallylines_prompt_text_is_unchanged():
    assert system_prompt(as_of="2026-10-15", max_tool_calls=8) == \
        system_prompt(as_of="2026-10-15", max_tool_calls=8, company="Tallyline")
    assert "copilot for Tallyline, a fictional payments company" in system_prompt(as_of="2026-10-15", max_tool_calls=8)


# --- Snowflake: one database, two users and two roles per client ------------------------------------------

def test_a_snowflake_clients_setup_touches_only_its_own_objects(acme):
    sql = snowflake_sql(acme, (ROOT / "snowflake" / "setup.sql").read_text())
    assert "CREATE DATABASE IF NOT EXISTS RECON_ACME;" in sql
    assert "CREATE USER IF NOT EXISTS RECON_ACME_AGENT" in sql and "{{RECON_ACME_AGENT_PUBLIC_KEY}}" in sql
    for name in ("RECON_AGENT", "RECON_LOADER", "RECON_AGENT_ROLE", "RECON_LOADER_ROLE"):
        assert not re.search(rf"\b{name}\b", sql), name
    assert not re.search(r"\bRECON\.", sql) and not re.search(r"DATABASE RECON\b(?!_)", sql)
    agent_grants = [line for line in sql.splitlines() if line.startswith("GRANT") and "RECON_ACME_AGENT_ROLE" in line]
    on_objects = [re.search(r" ON (.+?) TO ", line).group(1) for line in agent_grants if " ON " in line]
    assert on_objects and all("RECON_ACME" in o or o == "WAREHOUSE RECON_WH" for o in on_objects)
    assert not any(re.search(r"\b(INSERT|UPDATE|DELETE|CREATE|OWNERSHIP)\b", line.split(" ON ")[0])
                   for line in agent_grants)


def test_tallylines_snowflake_setup_is_unchanged(tenants):
    template = (ROOT / "snowflake" / "setup.sql").read_text()
    assert snowflake_sql(tenants["tallyline"], template) == template
