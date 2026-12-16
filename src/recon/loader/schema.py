"""Raw-layer tables in the warehouse. Every source row keeps its Kafka coordinates for lineage."""

from __future__ import annotations

from recon.warehouse import WarehouseClient

_KAFKA_COLUMNS = """
    _topic VARCHAR NOT NULL,
    _partition INTEGER NOT NULL,
    _offset BIGINT NOT NULL,
    _loaded_at TIMESTAMPTZ NOT NULL DEFAULT current_timestamp"""

DDL = [
    "CREATE SCHEMA IF NOT EXISTS raw",
    "CREATE SCHEMA IF NOT EXISTS ref",
    f"""CREATE TABLE IF NOT EXISTS raw.processor_events (
        event_id VARCHAR PRIMARY KEY,
        schema_version INTEGER NOT NULL,
        event_type VARCHAR NOT NULL,
        object_id VARCHAR NOT NULL,
        charge_id VARCHAR NOT NULL,
        amount_minor BIGINT NOT NULL,
        currency VARCHAR NOT NULL,
        fx_rate DECIMAL(12, 6) NOT NULL,
        settlement_amount_minor BIGINT NOT NULL,
        occurred_at TIMESTAMPTZ NOT NULL,{_KAFKA_COLUMNS})""",
    f"""CREATE TABLE IF NOT EXISTS raw.bank_settlement_batches (
        event_id VARCHAR PRIMARY KEY,
        schema_version INTEGER NOT NULL,
        batch_id VARCHAR NOT NULL,
        value_date DATE NOT NULL,
        currency VARCHAR NOT NULL,
        batch_total_minor BIGINT NOT NULL,
        line_count INTEGER NOT NULL,{_KAFKA_COLUMNS})""",
    """CREATE TABLE IF NOT EXISTS raw.bank_settlement_lines (
        event_id VARCHAR NOT NULL,
        line_no INTEGER NOT NULL,
        line_id VARCHAR NOT NULL,
        batch_id VARCHAR NOT NULL,
        reference VARCHAR,
        direction VARCHAR NOT NULL,
        description VARCHAR NOT NULL,
        net_amount_minor BIGINT NOT NULL,
        PRIMARY KEY (event_id, line_no))""",
    f"""CREATE TABLE IF NOT EXISTS raw.ledger_journals (
        event_id VARCHAR PRIMARY KEY,
        schema_version INTEGER NOT NULL,
        journal_id VARCHAR NOT NULL,
        charge_id VARCHAR NOT NULL,
        entry_type VARCHAR NOT NULL,
        currency VARCHAR NOT NULL,
        posted_at TIMESTAMPTZ NOT NULL,
        posting_date DATE NOT NULL,{_KAFKA_COLUMNS})""",
    """CREATE TABLE IF NOT EXISTS raw.ledger_lines (
        event_id VARCHAR NOT NULL,
        line_no INTEGER NOT NULL,
        journal_id VARCHAR NOT NULL,
        account VARCHAR NOT NULL,
        debit_minor BIGINT NOT NULL,
        credit_minor BIGINT NOT NULL,
        PRIMARY KEY (event_id, line_no))""",
    """CREATE TABLE IF NOT EXISTS raw.dlq_log (
        topic VARCHAR NOT NULL,
        "partition" INTEGER NOT NULL,
        "offset" BIGINT NOT NULL,
        key VARCHAR,
        error_type VARCHAR NOT NULL,
        error VARCHAR NOT NULL,
        raw_value BLOB,
        logged_at TIMESTAMPTZ NOT NULL DEFAULT current_timestamp,
        PRIMARY KEY (topic, "partition", "offset"))""",
    """CREATE TABLE IF NOT EXISTS ref.fx_rates (
        rate_date DATE NOT NULL,
        currency VARCHAR NOT NULL,
        rate_to_usd DECIMAL(12, 6) NOT NULL,
        PRIMARY KEY (rate_date, currency))""",
]

SOURCE_TABLES = (
    "processor_events",
    "bank_settlement_batches",
    "bank_settlement_lines",
    "ledger_journals",
    "ledger_lines",
)


def databricks_ddl(statement: str) -> str:
    """The DuckDB DDL in Databricks SQL: STRING and TIMESTAMP types, backtick-quoted reserved words, no
    enforced primary keys (the loader's MERGE on the key columns keeps rows unique, as on Snowflake), and the
    Delta table feature that column defaults need."""
    import re

    s = statement.replace("TIMESTAMPTZ", "TIMESTAMP").replace("BLOB", "BINARY")
    s = re.sub(r"\bVARCHAR\b", "STRING", s)
    s = s.replace('"partition"', "`partition`").replace('"offset"', "`offset`")
    s = re.sub(r"\s+PRIMARY KEY(?=[,\n)])", " NOT NULL", s)    # column-level: a key is never null
    s = re.sub(r",\s*PRIMARY KEY \([^)]*\)\)$", ")", s)          # table-level: ..., PRIMARY KEY (a, b))
    if "DEFAULT" in s:
        s += " TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')"
    return s


def ddl(dialect: str) -> list[str]:
    """The same tables on Snowflake, with its type names. Its schemas come from snowflake/setup.sql, and its
    primary keys are not enforced (the loader's MERGE on the same key columns is what keeps them unique)."""
    if dialect == "duckdb":
        return DDL
    if dialect == "databricks":  # its schemas come from databricks/setup.sql
        return [databricks_ddl(s) for s in DDL if not s.startswith("CREATE SCHEMA")]
    return [s.replace("TIMESTAMPTZ", "TIMESTAMP_TZ").replace("BLOB", "BINARY")
            for s in DDL if not s.startswith("CREATE SCHEMA")]


def ensure_schema(wh: WarehouseClient) -> None:
    for statement in ddl(wh.dialect):
        wh.execute(statement)
