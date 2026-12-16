"""Databricks implementation of WarehouseClient (Slice 12: a client on Databricks Free Edition).

OAuth machine-to-machine only: each connection logs in as one service principal (the loader or the agent)
with its own client ID and secret, then checks that current_user() is that service principal before
returning, so a misconfigured secret can never quietly run as someone else. Its catalog is the client's
catalog; the wall between clients is Unity Catalog grants (databricks/setup.sql), not this code.

Three differences from DuckDB and Snowflake the rest of the code relies on:
- Identifiers are quoted with backticks (double quotes are string literals in Databricks SQL).
- Parameters are native and positional (`?`); bytes go as hex text and are turned back with unhex().
- There are no multi-statement transactions: every write is an idempotent MERGE on its key, so a batch that
  fails half way is simply loaded again.
"""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from typing import Any

from recon.config import DatabricksLogin, DatabricksSettings

# OAuth scopes each kind of call asks for. The SDK asks for "all-apis" unless told otherwise, and the
# service principals' secrets are deliberately not given that scope (setup: loader = sql + files,
# agent = sql:restricted-query), so every login names the narrow scope it needs.
# A token can only ask for what its secret allows: "sql" is read + write SQL, "sql:restricted-query" is
# read-only queries (SELECT, DESCRIBE), "files" is read + write files. The agent's secret only has
# sql:restricted-query, so even its token can't write, before Unity Catalog grants are checked.
SQL_SCOPES = ["sql"]
AGENT_SQL_SCOPES = ["sql:restricted-query"]
FILES_SCOPES = ["files"]

# Native parameters per statement. Kept well under the server's limits; the loader sizes its chunks to fit.
MAX_PARAMS = 250


def _credentials(dbx: DatabricksSettings, login: DatabricksLogin):
    from databricks.sdk.core import Config, oauth_service_principal

    config = Config(host=f"https://{dbx.host}", client_id=login.client_id, client_secret=login.client_secret,
                    scopes=AGENT_SQL_SCOPES if login.client_id == dbx.agent.client_id else SQL_SCOPES)
    return lambda: oauth_service_principal(config)


def access_token(dbx: DatabricksSettings, login: DatabricksLogin, scopes: list[str] = SQL_SCOPES) -> str:
    """A short-lived (about an hour) OAuth access token for one service principal, with only `scopes`.

    Used for dbt: dbt-databricks' OAuth login always asks for "all-apis", so instead of handing it the
    loader's secret it gets a token that can only run SQL and expires on its own.
    """
    from databricks.sdk.core import Config

    config = Config(host=f"https://{dbx.host}", client_id=login.client_id, client_secret=login.client_secret,
                    auth_type="oauth-m2m", scopes=scopes)
    header = config.authenticate()["Authorization"]
    if not header.startswith("Bearer "):
        raise RuntimeError("expected a bearer token from the Databricks OAuth login")
    return header.removeprefix("Bearer ")


def _param(value: Any) -> Any:
    return value.hex() if isinstance(value, (bytes, bytearray, memoryview)) else value


def connect(dbx: DatabricksSettings, login: DatabricksLogin, *, schema: str | None = None):
    if not (dbx.host and dbx.http_path and dbx.catalog):
        raise ValueError("DATABRICKS_HOST, DATABRICKS_HTTP_PATH and DATABRICKS_CATALOG must be set (see .env.example)")
    if not (login.client_id and login.client_secret):
        raise ValueError(f"no client ID or secret for service principal {login.client_id or '(unset)'}")
    from databricks import sql

    con = sql.connect(server_hostname=dbx.host, http_path=dbx.http_path, catalog=dbx.catalog, schema=schema,
                      credentials_provider=_credentials(dbx, login), user_agent_entry="payments-recon-copilot",
                      session_configuration={"TIMEZONE": "UTC"})
    cur = con.cursor()
    try:
        cur.execute("SELECT current_user()")
        who = cur.fetchone()[0]
    finally:
        cur.close()
    if who != login.client_id:  # a service principal's current_user() is its application ID
        con.close()
        raise RuntimeError(f"connected as {who}, expected service principal {login.client_id}")
    return con


class DatabricksClient:
    dialect = "databricks"
    max_params = MAX_PARAMS

    def __init__(self, dbx: DatabricksSettings, login: DatabricksLogin | None = None, *, schema: str | None = None):
        self.login = login or dbx.loader
        self._con = connect(dbx, self.login, schema=schema)

    def execute(self, sql: str, params: Sequence[Any] = ()) -> list[tuple]:
        cur = self._con.cursor()
        try:
            cur.execute(sql, [_param(p) for p in params] if params else None)
            return [tuple(row) for row in cur.fetchall()] if cur.description else []
        finally:
            cur.close()

    def executemany(self, sql: str, rows: Sequence[Sequence[Any]]) -> None:
        for row in rows:
            self.execute(sql, row)

    @contextmanager
    def transaction(self) -> Iterator[None]:
        """No multi-statement transactions on Databricks SQL. Every write is an idempotent MERGE, so a failed
        batch is retried as a whole and inserts nothing twice."""
        yield

    def close(self) -> None:
        self._con.close()
