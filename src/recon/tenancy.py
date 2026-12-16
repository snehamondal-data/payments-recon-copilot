"""Clients (tenants): one YAML file each in tenants/, and the walls between them (Slice 11).

Onboarding a new client is one file in tenants/ plus the commands in the README. Each client gets its own:

  data        its own warehouse: a DuckDB file under its data_dir, or its own Snowflake database
  identities  its own loader and agent users and roles (RECON_<ID>_LOADER / RECON_<ID>_AGENT)
  keys        its own folder, secrets/<id>/ (Tallyline, the first client, keeps secrets/)
  Kafka       its own topic prefix
  MCP server  its own container and port, holding only that client's agent key

Two checks back the walls up at runtime: the loader stamps each warehouse with its client (ref.tenant) and
refuses to load into a warehouse stamped for another, and the MCP server refuses to open a warehouse that is
not stamped with its own client. `python -m recon.tenancy check` proves no two clients share anything.

  python -m recon.tenancy list
  python -m recon.tenancy env brightwell      # export lines: eval "$(python -m recon.tenancy env brightwell)"
  python -m recon.tenancy check
  python -m recon.tenancy snowflake-sql brightwell   # setup.sql for this client's database, users and roles
  python -m recon.tenancy stamp brightwell           # stamp the client's warehouse (as its loader), nothing else
  python -m recon.tenancy airflow-clients            # regenerate airflow/include/clients.json from tenants/
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from pathlib import Path

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

ROOT = Path(__file__).resolve().parents[2]
TENANTS_DIR = ROOT / "tenants"
FIRST_TENANT = "tallyline"  # the original client: keeps the original names, paths and Snowflake objects
AIRFLOW_CLIENTS = ROOT / "airflow" / "include" / "clients.json"
CONTAINER_ROOT = "/opt/recon"  # where the scheduler mounts the repo's files (airflow/docker-compose.override.yml)


class TenantMismatch(RuntimeError):
    """A warehouse stamped for one client was opened for another."""


class Tenant(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    tenant_id: str = Field(pattern=r"^[a-z][a-z0-9_]{1,30}$")
    display_name: str = Field(min_length=1)
    seed: int  # synthetic data only: which generated scenario this client gets
    topic_prefix: str = Field(pattern=r"^([a-z0-9_]+\.)?$")
    data_dir: str
    mcp_port: int = Field(ge=1024, le=65535)
    # Where the client's data lives: each client stays on the platform it already uses (Slice 12).
    platform: Literal["snowflake", "databricks"] = "snowflake"
    snowflake_database: str | None = Field(default=None, pattern=r"^[A-Z][A-Z0-9_]*$")
    databricks_catalog: str | None = Field(default=None, pattern=r"^[a-z][a-z0-9_]*$")
    databricks_host: str = ""  # e.g. dbc-xxxx.cloud.databricks.com: not secret
    databricks_http_path: str = ""  # the SQL warehouse's HTTP path: not secret
    # Service principals' application IDs: not secret (their OAuth secrets live in secrets/<id>/, see env()).
    databricks_loader_client_id: str = ""
    databricks_agent_client_id: str = ""

    @model_validator(mode="after")
    def _platform_settings(self) -> Tenant:
        if self.platform == "snowflake" and not self.snowflake_database:
            raise ValueError(f"{self.tenant_id}: a Snowflake client needs snowflake_database")
        if self.platform == "databricks" and not self.databricks_catalog:
            raise ValueError(f"{self.tenant_id}: a Databricks client needs databricks_catalog")
        return self

    @property
    def _base(self) -> str:
        return "RECON" if self.tenant_id == FIRST_TENANT else f"RECON_{self.tenant_id.upper()}"

    @property
    def loader_user(self) -> str:
        return f"{self._base}_LOADER"

    @property
    def loader_role(self) -> str:
        return f"{self._base}_LOADER_ROLE"

    @property
    def agent_user(self) -> str:
        return f"{self._base}_AGENT"

    @property
    def agent_role(self) -> str:
        return expected_agent_role(self.tenant_id)

    @property
    def secrets_dir(self) -> str:
        return "secrets" if self.tenant_id == FIRST_TENANT else f"secrets/{self.tenant_id}"

    def env(self) -> dict[str, str]:
        """The settings that make every command (generate, load, dbt, copilot, MCP server) work on this client.
        Never a secret: a Databricks client's OAuth secrets come from its own files (load_secret_file)."""
        data = self.data_dir.rstrip("/")
        common = {
            "TENANT_ID": self.tenant_id, "TENANT_NAME": self.display_name, "SEED": str(self.seed),
            "TOPIC_PREFIX": self.topic_prefix,
            "DUCKDB_PATH": f"{data}/warehouse.duckdb", "GROUND_TRUTH_PATH": f"{data}/ground_truth.duckdb",
            "COPILOT_DB_PATH": f"{data}/copilot.duckdb", "MCP_ACCESS_LOG": f"{data}/mcp_access.jsonl",
            "FX_RATES_PATH": f"{data}/ref/fx_rates.csv",
        }
        if self.platform == "databricks":
            return common | {
                "DATABRICKS_HOST": self.databricks_host, "DATABRICKS_HTTP_PATH": self.databricks_http_path,
                "DATABRICKS_CATALOG": self.databricks_catalog,
                "DATABRICKS_LOADER_CLIENT_ID": self.databricks_loader_client_id,
                "DATABRICKS_AGENT_CLIENT_ID": self.databricks_agent_client_id,
            }
        return common | {
            "SNOWFLAKE_DATABASE": self.snowflake_database,
            "SNOWFLAKE_LOADER_USER": self.loader_user, "SNOWFLAKE_LOADER_ROLE": self.loader_role,
            "SNOWFLAKE_LOADER_KEY_PATH": f"{self.secrets_dir}/recon_loader_rsa_key.p8",
            "SNOWFLAKE_AGENT_USER": self.agent_user, "SNOWFLAKE_AGENT_ROLE": self.agent_role,
            "SNOWFLAKE_AGENT_KEY_PATH": f"{self.secrets_dir}/recon_agent_rsa_key.p8",
        }


def expected_agent_role(tenant_id: str) -> str:
    """The only Snowflake role this client's MCP server may run as."""
    return "RECON_AGENT_ROLE" if tenant_id == FIRST_TENANT else f"RECON_{tenant_id.upper()}_AGENT_ROLE"


def load_tenants(folder: Path = TENANTS_DIR) -> dict[str, Tenant]:
    import yaml  # here, not at the top: the MCP server's image imports this module without PyYAML

    tenants = {}
    for path in sorted(folder.glob("*.yml")):
        tenant = Tenant.model_validate(yaml.safe_load(path.read_text()))
        if tenant.tenant_id != path.stem:
            raise ValueError(f"{path.name}: tenant_id must match the file name, not {tenant.tenant_id!r}")
        tenants[tenant.tenant_id] = tenant
    return tenants


def wall_problems(tenants: dict[str, Tenant]) -> list[str]:
    """Everything two clients must never share. An empty list means every wall is in place."""
    problems = []
    snowflake = lambda get: (lambda t: get(t) if t.platform == "snowflake" else None)  # noqa: E731
    fields = {
        "data_dir": lambda t: str(Path(t.data_dir)), "topic_prefix": lambda t: t.topic_prefix,
        "mcp_port": lambda t: t.mcp_port, "secrets_dir": lambda t: t.secrets_dir,
        "snowflake_database": lambda t: t.snowflake_database,
        "loader_user": snowflake(lambda t: t.loader_user), "agent_user": snowflake(lambda t: t.agent_user),
        "loader_role": snowflake(lambda t: t.loader_role), "agent_role": snowflake(lambda t: t.agent_role),
        "databricks_catalog": lambda t: t.databricks_catalog,
        "databricks service principal": None,  # loader and agent IDs, across and within clients: below
    }
    for name, get in fields.items():
        if get is None:
            continue
        seen: dict[object, str] = {}
        for tenant in tenants.values():
            value = get(tenant)
            if value in (None, ""):
                continue
            if value in seen:
                problems.append(f"{tenant.tenant_id} and {seen[value]} share {name} {value!r}")
            seen[value] = tenant.tenant_id
    principals: dict[str, str] = {}
    for tenant in tenants.values():
        for role, app_id in (("loader", tenant.databricks_loader_client_id), ("agent", tenant.databricks_agent_client_id)):
            if not app_id:
                continue
            who = f"{tenant.tenant_id}'s {role}"
            if app_id in principals:
                problems.append(f"{who} and {principals[app_id]} are the same service principal {app_id!r}")
            principals[app_id] = who
    dirs = {t.tenant_id: Path(t.data_dir) for t in tenants.values()}
    for a, pa in dirs.items():
        for b, pb in dirs.items():
            if a != b and pb != pa and pa in pb.parents:
                problems.append(f"{b}'s data_dir {pb} is inside {a}'s {pa}")
    return problems


# --- the stamp in each warehouse -------------------------------------------------------------------------

def ensure_tenant(wh, tenant_id: str) -> None:
    """Loader side: stamp an empty warehouse with its client, or check the stamp. Never loads across clients."""
    text = "STRING" if getattr(wh, "dialect", "") == "databricks" else "VARCHAR"
    wh.execute(f"CREATE TABLE IF NOT EXISTS ref.tenant (tenant_id {text} NOT NULL)")
    found = [row[0] for row in wh.execute("SELECT tenant_id FROM ref.tenant")]
    if not found:
        wh.execute("INSERT INTO ref.tenant (tenant_id) VALUES (?)", (tenant_id,))
    elif found != [tenant_id]:
        raise TenantMismatch(f"this warehouse belongs to {', '.join(found)}, not {tenant_id}: refusing to load")


def stamped_tenant(rows: list[dict]) -> str | None:
    """Agent side: the client a warehouse is stamped for, from SELECT tenant_id FROM ref.tenant."""
    ids = sorted({str(next(iter(r.values()))) for r in rows})
    if len(ids) > 1:
        raise TenantMismatch(f"this warehouse is stamped for more than one client: {ids}")
    return ids[0] if ids else None


# --- Snowflake setup per client --------------------------------------------------------------------------

def snowflake_sql(tenant: Tenant, template: str) -> str:
    """snowflake/setup.sql with the first client's database, users and roles renamed for this client.

    The warehouse (RECON_WH) and its resource monitor are shared compute; nothing that holds data is."""
    if tenant.tenant_id == FIRST_TENANT:
        return template
    renames = [  # longest names first, whole words only
        ("RECON_LOADER_ROLE", tenant.loader_role), ("RECON_AGENT_ROLE", tenant.agent_role),
        ("RECON_LOADER_PUBLIC_KEY", f"{tenant._base}_LOADER_PUBLIC_KEY"),
        ("RECON_AGENT_PUBLIC_KEY", f"{tenant._base}_AGENT_PUBLIC_KEY"),
        ("RECON_LOADER", tenant.loader_user), ("RECON_AGENT", tenant.agent_user),
    ]
    sql = template
    for old, new in renames:
        sql = re.sub(rf"\b{old}\b", new, sql)
    # The database: `DATABASE RECON`, `RECON.RAW` and the like, but never RECON_WH or RECON_MONITOR.
    sql = re.sub(r"\bRECON\b(?=\.|;|\s+TO\b|\s*$)", tenant.snowflake_database, sql, flags=re.M)
    sql = re.sub(r"(DATABASE (?:IF NOT EXISTS )?)RECON\b", rf"\g<1>{tenant.snowflake_database}", sql)
    return f"-- Rendered for client {tenant.tenant_id} ({tenant.display_name}).\n" + sql


# --- Databricks setup per client, and its secret files ----------------------------------------------------

def databricks_sql(tenant: Tenant, template: str) -> str:
    """databricks/setup.sql for this client: its catalog and its two service principals' application IDs."""
    if tenant.platform != "databricks":
        raise ValueError(f"{tenant.tenant_id} is on {tenant.platform}, not Databricks")
    missing = [n for n, v in (("databricks_loader_client_id", tenant.databricks_loader_client_id),
                              ("databricks_agent_client_id", tenant.databricks_agent_client_id)) if not v]
    if missing:
        raise ValueError(f"fill in {', '.join(missing)} in tenants/{tenant.tenant_id}.yml first")
    sql = (template.replace("{{CATALOG}}", tenant.databricks_catalog)
           .replace("{{LOADER_SP}}", tenant.databricks_loader_client_id)
           .replace("{{AGENT_SP}}", tenant.databricks_agent_client_id))
    return f"-- Rendered for client {tenant.tenant_id} ({tenant.display_name}).\n" + sql


def secret_file(tenant: Tenant, role: str) -> Path:
    """secrets/<id>/databricks_<role>.env (git-ignored): one line, <ID>_DATABRICKS_<ROLE>_SECRET=... Two files, so
    the loader's secret can go only where the loader runs and the agent's only into its MCP container."""
    if role not in ("loader", "agent"):
        raise ValueError(role)
    return ROOT / tenant.secrets_dir / f"databricks_{role}.env"


def load_secret_file(tenant_id: str, role: str) -> bool:
    """Load one role's secret into the environment (never overriding what is already set). Local runs only;
    containers get the file through docker compose's env_file instead."""
    from dotenv import load_dotenv

    tenants = load_tenants()
    if tenant_id not in tenants or tenants[tenant_id].platform != "databricks":
        return False
    path = secret_file(tenants[tenant_id], role)
    return path.exists() and load_dotenv(path, override=False)


# --- Airflow: one daily DAG and one triage DAG per client ------------------------------------------------

def airflow_clients(tenants: dict[str, Tenant]) -> list[dict]:
    """What the DAG files need per client, as plain JSON: they parse without the recon code (only the
    scheduler has it mounted). Names, paths and URLs only: no keys and no tokens, just the name of the
    environment variable that holds each client's token."""
    out = []
    for t in sorted(tenants.values(), key=lambda t: (t.tenant_id != FIRST_TENANT, t.tenant_id)):
        first = t.tenant_id == FIRST_TENANT
        suffix = "" if first else f"_{t.tenant_id}"
        out.append({
            "tenant_id": t.tenant_id, "display_name": t.display_name,
            "daily_dag_id": f"recon_daily{suffix}", "triage_dag_id": f"recon_triage{suffix}",
            "snapshot_asset": f"recon_daily_snapshot{suffix}",
            "consumer_group": "recon-airflow-loader" if first else f"recon-airflow-loader-{t.tenant_id}",
            "mcp_token_env": "MCP_AUTH_TOKEN" if first else f"MCP_AUTH_TOKEN_{t.tenant_id.upper()}",
            "engine": t.platform,
            # Snowflake clients stream through Kafka; Databricks clients send daily files to their volume.
            "ingest": "kafka" if t.platform == "snowflake" else "files",
            "env": {"TENANT_ID": t.tenant_id, "TENANT_NAME": t.display_name, "TOPIC_PREFIX": t.topic_prefix,
                    "WAREHOUSE_ENGINE": t.platform,
                    "MCP_URL": f"http://recon-mcp{'' if first else '-' + t.tenant_id}:8765/mcp"}
                   | ({"SNOWFLAKE_DATABASE": t.snowflake_database,
                       "SNOWFLAKE_LOADER_USER": t.loader_user, "SNOWFLAKE_LOADER_ROLE": t.loader_role,
                       "SNOWFLAKE_LOADER_KEY_PATH": f"{CONTAINER_ROOT}/{t.secrets_dir}/recon_loader_rsa_key.p8",
                       "SNOWFLAKE_AGENT_USER": t.agent_user, "SNOWFLAKE_AGENT_ROLE": t.agent_role}
                      if t.platform == "snowflake" else
                      {"DATABRICKS_HOST": t.databricks_host, "DATABRICKS_HTTP_PATH": t.databricks_http_path,
                       "DATABRICKS_CATALOG": t.databricks_catalog,
                       "DATABRICKS_LOADER_CLIENT_ID": t.databricks_loader_client_id,
                       "DATABRICKS_AGENT_CLIENT_ID": t.databricks_agent_client_id}),
        })
    return out


def stamp(tenant: Tenant, env: dict[str, str]) -> str:
    """Stamp the client's warehouse as its loader (DuckDB file, or Snowflake with WAREHOUSE_ENGINE=snowflake)."""
    from recon.config import load_settings

    settings = load_settings(env | tenant.env())
    if settings.warehouse_engine == "databricks":
        from recon.warehouse.databricks_client import DatabricksClient

        wh = DatabricksClient(settings.databricks, settings.databricks.loader)
        where = f"Databricks {settings.databricks.catalog} as {settings.databricks.loader.client_id}"
    elif settings.warehouse_engine == "snowflake":
        from recon.warehouse.snowflake_client import SnowflakeClient

        wh = SnowflakeClient(settings.snowflake, settings.snowflake.loader)
        where = f"Snowflake {settings.snowflake.database} as {settings.snowflake.loader.user}"
    else:
        from recon.warehouse import DuckDBClient

        settings.duckdb_path.parent.mkdir(parents=True, exist_ok=True)
        wh = DuckDBClient(settings.duckdb_path)
        wh.execute("CREATE SCHEMA IF NOT EXISTS ref")
        where = str(settings.duckdb_path)
    try:
        ensure_tenant(wh, tenant.tenant_id)
    finally:
        wh.close()
    return f"{where} is stamped for {tenant.tenant_id}"


# --- CLI -------------------------------------------------------------------------------------------------

def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m recon.tenancy")
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("list")
    sub.add_parser("check")
    sub.add_parser("airflow-clients")
    for name in ("env", "snowflake-sql", "databricks-sql", "stamp"):
        sub.add_parser(name).add_argument("tenant")
    args = parser.parse_args(argv)
    tenants = load_tenants()
    if args.cmd == "list":
        for t in tenants.values():
            where = (f"snowflake={t.snowflake_database}" if t.platform == "snowflake"
                     else f"databricks={t.databricks_catalog}")
            print(f"{t.tenant_id:<14} {t.display_name:<16} data={t.data_dir:<24} {where:<28} mcp_port={t.mcp_port}")
        return 0
    if args.cmd == "check":
        problems = wall_problems(tenants)
        for p in problems:
            print(f"WALL BROKEN: {p}")
        print(f"{len(tenants)} clients, {'no shared data, identities, keys, topics or ports' if not problems else f'{len(problems)} problems'}")
        return 1 if problems else 0
    if args.cmd == "airflow-clients":
        AIRFLOW_CLIENTS.parent.mkdir(parents=True, exist_ok=True)
        AIRFLOW_CLIENTS.write_text(json.dumps(airflow_clients(tenants), indent=2) + "\n")
        print(f"wrote {AIRFLOW_CLIENTS.relative_to(ROOT)}: {', '.join(tenants)}")
        return 0
    if args.tenant not in tenants:
        print(f"unknown client {args.tenant!r}; known: {', '.join(tenants)}", file=sys.stderr)
        return 2
    tenant = tenants[args.tenant]
    if args.cmd == "env":
        for key, value in tenant.env().items():
            print(f"export {key}='{value}'")
        return 0
    if args.cmd == "stamp":
        from dotenv import load_dotenv

        load_dotenv(ROOT / ".env")
        load_secret_file(tenant.tenant_id, "loader")
        try:
            print(stamp(tenant, dict(os.environ)))
        except TenantMismatch as err:
            print(f"refused: {err}", file=sys.stderr)
            return 1
        return 0
    if args.cmd == "databricks-sql":
        try:
            print(databricks_sql(tenant, (ROOT / "databricks" / "setup.sql").read_text()))
        except ValueError as err:
            print(err, file=sys.stderr)
            return 2
        return 0
    print(snowflake_sql(tenant, (ROOT / "snowflake" / "setup.sql").read_text()))
    return 0


if __name__ == "__main__":
    sys.exit(main())
