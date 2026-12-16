"""Brightwell on Databricks (Slice 12), offline: no workspace needed. Live checks: tests/live_databricks (-m databricks).

What these prove without a connection: daily files load exactly like the Kafka path; the Databricks SQL the loader
and the snapshots send is well-formed; the setup SQL gives the agent SELECT only, on its own catalog; secrets are
split by role; and the MCP server refuses the loader's secret.
"""

import re
from types import SimpleNamespace

import pytest

from helpers import FakeDLQ, as_raw_messages, load_all
from recon.config import load_settings
from recon.copilot.store import _databricks_ddl
from recon.generator import build_scenario
from recon.landing import ExportFile, export, load_files, messages
from recon.loader.schema import databricks_ddl, ddl, ensure_schema
from recon.loader.sink import DLQ_LOG, INSERTS, Sink, insert_rows
from recon.mcp_server import RefuseToStart, check_agent_identity, check_http_mode
from recon.tenancy import ROOT, Tenant, databricks_sql, load_tenants
from recon.warehouse import DuckDBClient

TABLES = ("processor_events", "bank_settlement_batches", "bank_settlement_lines", "ledger_journals", "ledger_lines",
          "dlq_log")


# --- files land in a volume, then the same Sink -----------------------------------------------------------

@pytest.fixture(scope="module")
def brightwell_files(tmp_path_factory):
    scenario = build_scenario(7)
    folder = tmp_path_factory.mktemp("exports")
    return scenario, {str(p.relative_to(folder)): p.read_text() for p in export(scenario, folder)}


def test_one_file_per_source_per_day(brightwell_files):
    scenario, files = brightwell_files
    assert sorted(files) == [f"{t}/{scenario.as_of}.jsonl" for t in ("bank.settlements", "ledger.entries",
                                                                       "processor.events")]
    assert ExportFile.parse("processor.events/2026-10-15.jsonl").day.isoformat() == "2026-10-15"
    with pytest.raises(ValueError):
        ExportFile.parse("anything/2026-10-15.jsonl")


def test_files_load_exactly_like_kafka_and_twice_loads_nothing(brightwell_files, tmp_path):
    scenario, files = brightwell_files
    from_files = DuckDBClient(tmp_path / "files.duckdb")
    from_kafka = DuckDBClient(tmp_path / "kafka.duckdb")
    try:
        ensure_schema(from_files)
        ensure_schema(from_kafka)
        first = load_files(from_files, files, log=lambda *_: None)
        again = load_files(from_files, files, log=lambda *_: None)
        load_all(Sink(from_kafka, FakeDLQ()), as_raw_messages(scenario))
        for table in TABLES:
            n = from_files.execute(f"SELECT count(*) FROM raw.{table}")[0][0]
            assert n == from_kafka.execute(f"SELECT count(*) FROM raw.{table}")[0][0] > 0, table
        assert first.rejected == 8 and again.rows_inserted == 0 and again.received == 0
        assert from_files.execute("SELECT count(*) FROM raw.loaded_files")[0][0] == 3
    finally:
        from_files.close()
        from_kafka.close()


def test_a_files_lineage_is_source_day_and_line(brightwell_files):
    scenario, files = brightwell_files
    relative = f"processor.events/{scenario.as_of}.jsonl"
    batch = messages(ExportFile.parse(relative), files[relative], "brightwell.")
    assert batch[0].topic == "brightwell.processor.events"
    assert batch[0].partition == int(scenario.as_of.strftime("%Y%m%d")) and [m.offset for m in batch[:3]] == [0, 1, 2]


# --- the SQL the loader, the snapshots and the audit store send to Databricks -----------------------------

def test_databricks_ddl_uses_its_types_and_quoting():
    statements = ddl("databricks")
    joined = "\n".join(statements)
    assert "VARCHAR" not in joined and "TIMESTAMPTZ" not in joined and "BLOB" not in joined
    assert '"partition"' not in joined and "`partition`" in joined
    assert "PRIMARY KEY" not in joined and not any(s.startswith("CREATE SCHEMA") for s in statements)
    assert "event_id STRING NOT NULL" in statements[0]  # the key stays non-null without PRIMARY KEY
    assert all("allowColumnDefaults" in s for s in statements if "DEFAULT" in s)


def test_merge_statements_use_backticks_hex_and_one_parameter_per_value():
    sql = DLQ_LOG.statement(3, "databricks")
    assert sql.startswith("MERGE INTO raw.dlq_log") and "unhex(c7) AS raw_value" in sql and '"' not in sql
    assert sql.count("?") == 3 * len(DLQ_LOG.columns)
    events = INSERTS["processor_events"].statement(1, "databricks")
    assert "CAST(c10 AS TIMESTAMP) AS occurred_at" in events and "ON t.event_id = s.event_id" in events


class CapWarehouse:
    """Records statements; caps parameters like Databricks does."""
    dialect, max_params = "databricks", 250

    def __init__(self):
        self.calls = []

    def execute(self, sql, params=()):
        self.calls.append(len(params))
        return []


def test_batches_stay_under_the_parameter_cap():
    wh = CapWarehouse()
    rows = [tuple(range(len(INSERTS["processor_events"].columns)))] * 100
    insert_rows(wh, INSERTS["processor_events"], rows)
    assert all(n <= 250 for n in wh.calls) and sum(wh.calls) == 100 * len(INSERTS["processor_events"].columns)


def test_the_audit_store_on_databricks_uses_an_identity_column_and_text_json():
    audit, resolutions = _databricks_ddl()
    assert "GENERATED BY DEFAULT AS IDENTITY" in audit and "nextval" not in audit
    assert " JSON " not in audit + resolutions and "payload STRING NOT NULL" in audit


def test_snapshot_tables_translate_too():
    from recon.orchestration import _ddl

    for statement in (databricks_ddl(s) for s in _ddl("duckdb")):
        assert "TIMESTAMPTZ" not in statement and "PRIMARY KEY" not in statement and "VARCHAR" not in statement


# --- setup SQL: the wall in Unity Catalog ------------------------------------------------------------------

@pytest.fixture(scope="module")
def brightwell_sql():
    t = load_tenants()["brightwell"]
    filled = Tenant(**(t.model_dump() | {"databricks_loader_client_id": "loader-app-id",
                                         "databricks_agent_client_id": "agent-app-id"}))
    return databricks_sql(filled, (ROOT / "databricks" / "setup.sql").read_text())


def test_setup_needs_both_service_principals():
    with pytest.raises(ValueError, match="databricks_loader_client_id"):
        databricks_sql(Tenant(**(load_tenants()["brightwell"].model_dump() | {"databricks_loader_client_id": ""})),
                       (ROOT / "databricks" / "setup.sql").read_text())


def test_the_agent_gets_select_only_on_its_own_raw_ref_and_marts(brightwell_sql):
    agent = [line for line in brightwell_sql.splitlines() if line.startswith("GRANT") and "`agent-app-id`" in line]
    privileges = {p.strip() for line in agent for p in line.removeprefix("GRANT ").split(" ON ")[0].split(",")}
    assert privileges == {"USE CATALOG", "USE SCHEMA", "SELECT"}
    objects = {re.search(r" ON (?:CATALOG|SCHEMA) (\S+) TO", line).group(1) for line in agent}
    assert objects == {"recon_brightwell", "recon_brightwell.raw", "recon_brightwell.ref", "recon_brightwell.marts"}


def test_other_clients_cannot_even_browse_and_nothing_else_is_touched(brightwell_sql):
    assert "REVOKE BROWSE ON CATALOG recon_brightwell FROM `account users`;" in brightwell_sql
    sql_only = "\n".join(line for line in brightwell_sql.splitlines() if not line.lstrip().startswith("--"))
    names = set(re.findall(r"\b(?:CATALOG|SCHEMA|VOLUME) ([a-z_]+)", sql_only))
    assert names <= {"recon_brightwell"}, names
    assert "{{" not in brightwell_sql
    assert "GRANT READ VOLUME, WRITE VOLUME ON VOLUME recon_brightwell.landing.exports TO `loader-app-id`;" in brightwell_sql


# --- secrets by role, and the server's checks --------------------------------------------------------------

DBX = {"TENANT_ID": "brightwell", "WAREHOUSE_ENGINE": "databricks", "DATABRICKS_HOST": "h", "DATABRICKS_HTTP_PATH": "p",
       "DATABRICKS_CATALOG": "recon_brightwell", "DATABRICKS_LOADER_CLIENT_ID": "loader-app-id",
       "DATABRICKS_AGENT_CLIENT_ID": "agent-app-id", "MCP_AUTH_TOKEN": "t" * 40}


def test_each_clients_secrets_are_read_by_its_own_names():
    s = load_settings(DBX | {"BRIGHTWELL_DATABRICKS_AGENT_SECRET": "a-secret",
                             "BRIGHTWELL_DATABRICKS_LOADER_SECRET": "l-secret"})
    assert s.databricks.agent.client_secret == "a-secret" and s.databricks.loader.client_secret == "l-secret"
    assert "a-secret" not in repr(s) and "l-secret" not in repr(s)
    other = load_settings(DBX | {"TENANT_ID": "tallyline", "BRIGHTWELL_DATABRICKS_AGENT_SECRET": "a-secret"})
    assert other.databricks.agent.client_secret == ""  # another client never picks up Brightwell's secret


def test_the_server_needs_the_agent_and_refuses_the_loader():
    with pytest.raises(RefuseToStart, match="no agent service principal"):
        check_agent_identity(load_settings(DBX))
    agent_only = DBX | {"BRIGHTWELL_DATABRICKS_AGENT_SECRET": "a-secret"}
    check_agent_identity(load_settings(agent_only))
    check_http_mode(load_settings(agent_only))
    with pytest.raises(RefuseToStart, match="loader's Databricks secret is set here"):
        check_http_mode(load_settings(agent_only | {"BRIGHTWELL_DATABRICKS_LOADER_SECRET": "l-secret"}))
    with pytest.raises(ValueError, match="different Databricks service principals"):  # refused even earlier
        load_settings(agent_only | {"DATABRICKS_AGENT_CLIENT_ID": "x", "DATABRICKS_LOADER_CLIENT_ID": "x"})


def test_the_dbt_project_has_a_databricks_spelling_for_every_dispatch_macro():
    macros = (ROOT / "dbt" / "macros" / "portability.sql").read_text()
    dispatched = set(re.findall(r"adapter\.dispatch\('(\w+)'", macros))
    for name in dispatched:
        assert f"databricks__{name}" in macros, name
    assert "databricks__listagg" in macros
    profile = (ROOT / "dbt" / "profiles.yml").read_text()
    assert "type: databricks" in profile and "DATABRICKS_LOADER_TOKEN" in profile
    assert "client_secret" not in profile  # dbt gets a short-lived token, never a secret
    assert "DATABRICKS_AGENT" not in profile  # dbt runs as the loader, never the agent


def test_every_databricks_login_asks_for_a_narrow_scope_not_all_apis(monkeypatch):
    # The SDK asks for "all-apis" unless told otherwise; the secrets are deliberately not given it.
    databricks_sdk = pytest.importorskip("databricks.sdk")
    import databricks.sdk.core

    from recon import landing
    from recon.warehouse import databricks_client as dc

    seen = []

    class FakeConfig:
        def __init__(self, **kwargs):
            seen.append(kwargs)

        def authenticate(self):
            return {"Authorization": "Bearer short-lived"}

    monkeypatch.setattr(databricks.sdk.core, "Config", FakeConfig)
    monkeypatch.setattr(databricks_sdk, "WorkspaceClient", lambda **kwargs: seen.append(kwargs))
    dbx = SimpleNamespace(host="h", loader=SimpleNamespace(client_id="l", client_secret="s"),
                          agent=SimpleNamespace(client_id="a", client_secret="t"))
    dc._credentials(dbx, dbx.agent)  # the agent's token can only run read-only queries
    dc._credentials(dbx, dbx.loader)
    assert dc.access_token(dbx, dbx.loader) == "short-lived"
    landing._workspace(SimpleNamespace(databricks=dbx))
    assert [k["scopes"] for k in seen] == [["sql:restricted-query"], ["sql"], ["sql"], ["files"]]
