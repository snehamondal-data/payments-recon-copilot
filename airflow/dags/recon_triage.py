"""
### recon_triage

Scheduled triage (Slice 9d): the copilot **proposes** a diagnosis for each new exception. It never approves
or applies anything. Every proposal lands in the review queue as proposed, marked `proposed_by =
scheduled_triage` with this DAG run's ID, and a human approves, rejects or resolves it
(`python -m recon.copilot queue`).

Runs when `recon_daily`'s `dbt_build` updates the `recon_daily_snapshot` asset, for the as-of date in the
asset event (several queued events: each date, in order). Every run also catches up on snapshot dates
not yet finished, oldest first, because Airflow can drop an asset event that arrives while a triage run
is already queued. Trigger it by hand with `{"as_of": "2026-10-16"}` as the run conf to re-run one date,
which proposes nothing already proposed, or with no conf to only catch up.

**One DAG per client** (Slice 11): `recon_triage` for Tallyline on `recon_daily_snapshot`,
`recon_triage_<id>` for every other client on its own `recon_daily_snapshot_<id>`. Each connects only to
its own client's MCP container with its own token (the env variable named in `include/clients.json`).

1. `triage`: for each date, read its exceptions from the snapshot, connect to the client's MCP container
   (`recon-mcp`, or `recon-mcp-<id>`: the only place that client's agent key lives) pinned to that date,
   skip what already has a proposal for the same content, prompt version and model, and diagnose the rest up to `TRIAGE_MAX_EXCEPTIONS` (10) and `TRIAGE_MAX_COST_USD`
   (0.50) for the whole run. Proposals and audit events go to the client's own `COPILOT` schema (`RECON.COPILOT` for Tallyline) as its own loader.
2. `summary`: log what was triaged, skipped and left over, and the cost.

`TRIAGE_MODEL_MODE=fake` (the default) uses a scripted model: no API calls, no cost. `live` uses `RECON_MODEL`.
"""

from __future__ import annotations

import json
import logging
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.sdk import Asset, dag, get_current_context, task

log = logging.getLogger(__name__)
# Every client's names and paths (no keys, no tokens). JSON, so parsing needs no recon code.
CLIENTS = json.loads((Path(__file__).absolute().parents[1] / "include" / "clients.json").read_text())


def use_client(client: dict) -> None:
    """Point this task's process at one client, with that client's own MCP token. Each task runs in its own
    process, so this never leaks to another client's task."""
    import os

    os.environ.update(client["env"])
    os.environ["MCP_AUTH_TOKEN"] = os.environ.get(client["mcp_token_env"], "")


def as_of_dates(snapshot: Asset) -> list[str]:
    """The dates to triage: from the triggering asset events, or {"as_of": ...} in a manual run's conf."""
    ctx = get_current_context()
    conf = ctx["dag_run"].conf or {}
    if conf.get("as_of"):
        return [conf["as_of"]]
    events = ctx["triggering_asset_events"][snapshot] if ctx.get("triggering_asset_events") else []
    # A manual run without conf has none: it only catches up on unfinished dates.
    return sorted({e.extra["as_of"] for e in events if (e.extra or {}).get("as_of")})


def make_triage(client: dict):
    snapshot = Asset(client["snapshot_asset"])  # emitted by this client's recon_daily dbt_build

    @dag(
        dag_id=client["triage_dag_id"],
        schedule=[snapshot],
        start_date=pendulum.datetime(2026, 10, 15, tz="UTC"),
        catchup=False,
        max_active_runs=1,  # one triage at a time, so two runs never race to propose for the same exception
        default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
        tags=["recon", client["engine"], "copilot", f"client:{client['tenant_id']}"],
        doc_md=__doc__,
    )
    def recon_triage():
        @task
        def triage() -> list[dict]:
            from datetime import date

            from recon.config import load_settings
            from recon.triage import run

            use_client(client)
            settings = load_settings()
            if settings.tenant_id != client["tenant_id"]:
                raise RuntimeError(f"settings are for {settings.tenant_id}, not {client['tenant_id']}")
            if settings.warehouse_engine not in ("snowflake", "databricks"):
                raise RuntimeError(f"recon_triage runs on Snowflake or Databricks, not {settings.warehouse_engine}")
            dates = [date.fromisoformat(d) for d in as_of_dates(snapshot)]
            log.info("%s: triaging %s in %s mode", client["tenant_id"], [d.isoformat() for d in dates],
                     settings.triage_model_mode)
            return run(dates, dag_run_id=get_current_context()["run_id"], settings=settings, log=log.info)

        @task
        def summary(results: list[dict]) -> list[dict]:
            from recon.triage import summary_lines

            for line in summary_lines(results):
                log.info(line)
            return [{k: v for k, v in r.items() if k != "proposals"} for r in results]

        summary(triage())

    return recon_triage()


for _client in CLIENTS:
    make_triage(_client)
