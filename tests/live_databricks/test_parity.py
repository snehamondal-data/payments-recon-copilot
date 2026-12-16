"""Brightwell's marts on Databricks equal the same pipeline on DuckDB, row for row (seed 7, its as-of date)."""

import datetime
import decimal
import sys

import pytest

from recon.generator import build_scenario
from recon.tenancy import ROOT

pytestmark = pytest.mark.databricks
sys.path.insert(0, str(ROOT / "tests"))

MARTS = ("recon_exceptions", "recon_items", "recon_matches", "recon_pending")


def value(x):
    if isinstance(x, bool) or x is None:
        return x
    if isinstance(x, (int, float, decimal.Decimal)):
        return decimal.Decimal(str(x)).normalize()
    if isinstance(x, datetime.datetime):
        return (x.astimezone(datetime.timezone.utc).replace(tzinfo=None) if x.tzinfo else x).isoformat()
    if isinstance(x, datetime.date):
        return x.isoformat()
    return x


@pytest.fixture(scope="module")
def duckdb_reference(tmp_path_factory):
    import duckdb

    from helpers import build_recon_warehouse

    warehouse, _, _ = build_recon_warehouse(build_scenario(7), tmp_path_factory.mktemp("bw"), tenant_id="brightwell")
    con = duckdb.connect(str(warehouse), read_only=True)
    yield con
    con.close()


@pytest.mark.parametrize("table", MARTS)
def test_marts_match_duckdb(duckdb_reference, agent, table):
    columns = [r[0] for r in duckdb_reference.execute(
        "SELECT column_name FROM information_schema.columns WHERE table_schema = 'marts' AND table_name = ? "
        "ORDER BY ordinal_position", [table]).fetchall()]
    select = ", ".join(f"`{c}`" for c in columns)
    expected = sorted(tuple(value(v) for v in r) for r in duckdb_reference.execute(
        f"SELECT {', '.join(columns)} FROM marts.{table}").fetchall())
    actual = sorted(tuple(value(v) for v in r) for r in agent.execute(
        f"SELECT {select} FROM recon_brightwell.marts.{table}"))
    assert len(actual) == len(expected) and actual == expected
