"""
### recon_daily

One reconciliation day on the client's own platform (**Snowflake** for Tallyline, **Databricks** for Brightwell),
with the DAG run's **logical date as the as-of date**. A backfill over a range of dates replays the reconciliation day by day, so pending
settlements turn into exceptions on the day their T+2 business-day window closes.

1. `load_new_messages`: read what is new on the Kafka source topics (internal listener), up to the
   current end of each partition, then exit. Idempotent by `event_id`. Runs as `RECON_LOADER`.
2. `dbt_build`: `dbt build --target snowflake` with `as_of` = the logical date, then snapshot that
   date's pending settlements and exceptions into `MARTS.RECON_DAILY_SNAPSHOT`, in the same task.
3. `recheck_pending`: compare this date's snapshot with the previous date's. Charges that were pending
   and are now exceptions are newly closed windows. Replaces this date's rows in `MARTS.RECON_DAILY_RUNS`
   and `MARTS.RECON_WINDOW_HISTORY`.
4. `summary`: log the backlog and the newly closed windows, from the snapshot. Read-only.

The marts hold one as-of date at a time (the last one built), so nothing after `dbt_build` reads them:
every task is safe to re-run for its logical date at any time, even after later dates were built.
The tasks that write to Snowflake share the one-slot pool `recon_snowflake_writes`, so a scheduled run
and a backfill can't interleave a build and its snapshot.

**One DAG per client** (Slice 11), generated from `include/clients.json` (itself generated from the repo's
`tenants/*.yml` by `python -m recon.tenancy airflow-clients`): `recon_daily` for Tallyline, `recon_daily_<id>`
for every other client. Each task first points its process at its own client: its Snowflake database, its
loader user and key, its Kafka topics and consumer group. The one-slot pool is shared, so two clients'
builds never run at once on the shared compute warehouse.

The copilot is not here on purpose. `dbt_build` emits the `recon_daily_snapshot` asset with its as-of date,
and the separate `recon_triage` DAG (Slice 9d) runs on it: it only proposes, and a human approves.
"""

from __future__ import annotations

import json
import logging
from datetime import date, timedelta
from pathlib import Path

import pendulum
from airflow.sdk import Asset, dag, get_current_context, task

log = logging.getLogger(__name__)
POOL = "recon_snowflake_writes"  # one slot (airflow_settings.yaml), shared by every client
# Every client's names and paths (no keys, no tokens). JSON, so parsing needs no recon code.
CLIENTS = json.loads((Path(__file__).absolute().parents[1] / "include" / "clients.json").read_text())


def use_client(client: dict) -> None:
    """Point this task's process at one client. Each task runs in its own process, so this never leaks."""
    import os

    os.environ.update(client["env"])


def as_of_date() -> date:
    """The logical date (UTC calendar day). A manual run without one falls back to when it was scheduled."""
    ctx = get_current_context()
    when = ctx.get("logical_date") or ctx["dag_run"].run_after
    return pendulum.instance(when).in_timezone("UTC").date()


def client_loader(client: dict):
    """This client's settings and a connection as its loader: on Snowflake (RECON_*_LOADER) or on Databricks
    (its loader service principal). Never as its agent."""
    from recon.config import load_settings

    use_client(client)
    settings = load_settings()
    if settings.tenant_id != client["tenant_id"]:
        raise RuntimeError(f"settings are for {settings.tenant_id}, not {client['tenant_id']}")
    if settings.warehouse_engine == "databricks":
        from recon.warehouse.databricks_client import DatabricksClient

        return settings, DatabricksClient(settings.databricks, settings.databricks.loader)
    if settings.warehouse_engine == "snowflake":
        from recon.warehouse.snowflake_client import SnowflakeClient

        return settings, SnowflakeClient(settings.snowflake, settings.snowflake.loader)
    raise RuntimeError(f"recon_daily runs on Snowflake or Databricks, not {settings.warehouse_engine}")


def make_daily(client: dict):
    # Updated when a date's snapshot is written; the event's extra carries {"as_of": "YYYY-MM-DD"}.
    snapshot = Asset(client["snapshot_asset"])

    @dag(
        dag_id=client["daily_dag_id"],
        schedule="@daily",
        start_date=pendulum.datetime(2026, 10, 15, tz="UTC"),
        catchup=False,
        max_active_runs=1,  # backfills: pass --max-active-runs 1 too (make airflow-backfill does)
        default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
        tags=["recon", client["engine"], f"client:{client['tenant_id']}"],
        doc_md=__doc__,
    )
    def recon_daily():
        @task(pool=POOL)
        def load_new_messages() -> dict:
            settings, wh = client_loader(client)
            try:
                if client["ingest"] == "files":  # daily exports in the client's volume (Slice 12)
                    from recon.landing import load_from_volume

                    s = load_from_volume(wh, settings, log=log.info)
                    stats = {"received": s.received, "rows_inserted": s.rows_inserted, "rejected": s.rejected}
                else:
                    from recon.orchestration import load_new_messages as load

                    stats = load(wh, settings, group_id=client["consumer_group"], log=log.info)
            finally:
                wh.close()
            log.info("%s loaded: %s", client["tenant_id"], stats)
            return stats

        @task(pool=POOL, outlets=[snapshot])
        def dbt_build() -> dict:
            from recon.orchestration import snapshot_marts
            from recon.parity import dbt_build as build, dbt_summary

            day = as_of_date()
            use_client(client)  # dbt reads this client's database, loader user and key from the env
            target = client["engine"]  # snowflake or databricks: the dbt target of the same name
            summary = dbt_summary(build(target, day, Path(f"/tmp/recon_dbt/{client['tenant_id']}/{day}")))
            log.info("%s: dbt build --target %s --vars as_of=%s: %s", client["tenant_id"], target, day, summary)
            _, wh = client_loader(client)
            try:
                snap = snapshot_marts(wh, day)
            finally:
                wh.close()
            log.info("snapshot for %s: %s", day, snap)
            get_current_context()["outlet_events"][snapshot].extra = {"as_of": day.isoformat()}
            return summary | {"snapshot": snap}

        @task(pool=POOL)
        def recheck_pending() -> dict:
            from recon.orchestration import recheck_pending as recheck

            _, wh = client_loader(client)
            try:
                return recheck(wh, as_of_date())
            finally:
                wh.close()

        @task
        def summary(recheck: dict) -> dict:
            from recon.orchestration import summarize, summary_lines

            _, wh = client_loader(client)
            try:
                s = summarize(wh, as_of_date(), recheck)
            finally:
                wh.close()
            for line in summary_lines(s):
                log.info(line)
            return s

        checked = recheck_pending()
        load_new_messages() >> dbt_build() >> checked
        summary(checked)

    return recon_daily()


for _client in CLIENTS:
    make_daily(_client)
