"""The wall, measured on the real workspace: what Brightwell's agent service principal can and cannot do."""

import pytest

pytestmark = pytest.mark.databricks

# OP_NOT_SUPPORTED_READ_ONLY: the agent's token has the sql:restricted-query scope, so Databricks refuses any
# write in the session itself, before Unity Catalog grants are even checked.
DENIED = ("OP_NOT_SUPPORTED_READ_ONLY", "PERMISSION_DENIED", "INSUFFICIENT_PERMISSIONS", "does not have", "not authorized", "NO_SUCH_CATALOG",
          "SCHEMA_NOT_FOUND", "TABLE_OR_VIEW_NOT_FOUND", "CATALOG_NOT_FOUND")


def denied(agent, sql: str) -> bool:
    try:
        agent.execute(sql)
    except Exception as err:  # noqa: BLE001 - the connector raises its own ServerOperationError
        return any(word.lower() in str(err).lower() for word in DENIED)
    return False


def test_the_agent_is_who_it_says_and_reads_its_own_stamp(settings, agent):
    assert agent.execute("SELECT current_user()")[0][0] == settings.databricks.agent.client_id
    assert agent.execute("SELECT tenant_id FROM recon_brightwell.ref.tenant") == [("brightwell",)]


def test_the_agent_reads_raw_and_marts(agent):
    assert agent.execute("SELECT count(*) FROM recon_brightwell.raw.processor_events")[0][0] > 0
    assert agent.execute("SELECT count(*) FROM recon_brightwell.marts.recon_exceptions")[0][0] > 0


@pytest.mark.parametrize("sql", [
    "CREATE TABLE recon_brightwell.raw.agent_was_here (x INT)",
    "INSERT INTO recon_brightwell.ref.tenant VALUES ('someone_else')",
    "DELETE FROM recon_brightwell.raw.processor_events WHERE 1 = 0",
    "CREATE SCHEMA recon_brightwell.agent_schema",
])
def test_the_agent_cannot_write_anything(agent, sql):
    assert denied(agent, sql), f"the agent was allowed: {sql}"


@pytest.mark.parametrize("schema", ["copilot", "staging", "intermediate", "landing"])
def test_the_agent_cannot_use_the_schemas_it_does_not_need(agent, schema):
    assert denied(agent, f"SHOW TABLES IN recon_brightwell.{schema}"), schema


# Catalogs every Free Edition workspace shares with all its users: Databricks' read-only sample data and the
# workspace's own default sandbox. Neither holds client data (checked below); on a paid workspace each client's
# catalog would be bound to its own workspace instead. Any other catalog the agent can reach fails the test.
FREE_EDITION_SHARED = {"samples", "workspace"}


def test_the_agent_cannot_reach_another_clients_catalog(agent):
    """Unity Catalog has no DENY: anything 'account users' can read, the agent can read. This measures it."""
    visible = {row[0] for row in agent.execute("SHOW CATALOGS")}
    reachable = []
    for catalog in sorted(visible - {"recon_brightwell", "system"} - FREE_EDITION_SHARED):
        if not denied(agent, f"SHOW SCHEMAS IN `{catalog}`"):
            schemas = [r[0] for r in agent.execute(f"SHOW SCHEMAS IN `{catalog}`")
                       if r[0] not in ("information_schema",)]
            if schemas:
                reachable.append(f"{catalog} ({', '.join(schemas[:5])})")
    assert not reachable, f"the agent can reach other catalogs: {reachable}"


def test_the_shared_free_edition_catalogs_hold_no_client_data(agent):
    """The agent can see the shared catalogs, so prove none of our pipeline's tables are in them."""
    ours = {"processor_events", "ledger_entries", "bank_settlements", "recon_exceptions", "tenant"}
    found = []
    for catalog in sorted(FREE_EDITION_SHARED & {row[0] for row in agent.execute("SHOW CATALOGS")}):
        for (schema,) in agent.execute(f"SHOW SCHEMAS IN `{catalog}`"):
            if schema == "information_schema" or denied(agent, f"SHOW TABLES IN `{catalog}`.`{schema}`"):
                continue
            found += [f"{catalog}.{schema}.{r[1]}" for r in agent.execute(f"SHOW TABLES IN `{catalog}`.`{schema}`")
                      if r[1] in ours]
    assert not found, f"client tables in a shared catalog: {found}"
