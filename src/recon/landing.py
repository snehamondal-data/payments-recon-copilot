"""File landing for a client that sends daily exports instead of streaming events (Slice 12, Brightwell).

Brightwell's processor, bank and ledger each drop one file a day into its own Unity Catalog volume:

    /Volumes/<catalog>/landing/exports/<source>/<as_of>.jsonl     one message per line (key and value, base64)

The loader then reads every file it has not loaded yet and puts each line through the same Sink as the
Kafka path: the same contracts, the same dead-letter log for bad lines, the same idempotent MERGE on each
record's key. A file's lineage is kept in the raw tables: _topic is the source, _partition the export day
(yyyymmdd) and _offset the line number. Loading a file twice inserts nothing (MERGE), and raw.loaded_files
records what was loaded, by whom and when.

  python -m recon.landing export     # write today's files locally (the client's side, from the generator)
  python -m recon.landing upload     # copy them into the client's volume (as the loader service principal)
  python -m recon.landing load       # volume -> contracts -> raw tables, then dbt as usual

Why not Auto Loader: one client's daily exports are three small files a day. A Databricks job with Auto Loader
is the right tool at thousands of files or streaming; here it would duplicate the contract checks in Spark
for no gain. The volume is still the landing zone, so switching later changes only this loader.
"""

from __future__ import annotations

import argparse
import base64
import json
import sys
from dataclasses import dataclass
from datetime import date
from pathlib import Path

from recon.config import SOURCE_TOPICS, Settings, load_settings
from recon.loader.sink import BatchStats, RawMessage, Sink

LANDING_SCHEMA, VOLUME = "landing", "exports"
LOADED_FILES_DDL = """CREATE TABLE IF NOT EXISTS raw.loaded_files (
    path STRING NOT NULL,
    messages BIGINT NOT NULL,
    rows_inserted BIGINT NOT NULL,
    loaded_by STRING NOT NULL,
    loaded_at TIMESTAMP NOT NULL)"""


@dataclass(frozen=True)
class ExportFile:
    source: str  # processor.events | bank.settlements | ledger.entries
    day: date

    @property
    def relative(self) -> str:
        return f"{self.source}/{self.day.isoformat()}.jsonl"

    @classmethod
    def parse(cls, relative: str) -> ExportFile:
        source, name = relative.strip("/").split("/")[-2:]
        if source not in SOURCE_TOPICS or not name.endswith(".jsonl"):
            raise ValueError(f"not an export file: {relative}")
        return cls(source, date.fromisoformat(name.removesuffix(".jsonl")))


def volume_root(catalog: str) -> str:
    return f"/Volumes/{catalog}/{LANDING_SCHEMA}/{VOLUME}"


# --- the client's side: export files ---------------------------------------------------------------------

def export(scenario, folder: Path) -> list[Path]:
    """One file per source for the scenario's as-of date. Lines keep the exact bytes, poison included."""
    by_source: dict[str, list[str]] = {t: [] for t in SOURCE_TOPICS}
    for m in scenario.messages:
        by_source[m.topic].append(json.dumps({
            "key": base64.b64encode(m.key).decode() if m.key is not None else None,
            "value": base64.b64encode(m.value).decode()}))
    written = []
    for source, lines in by_source.items():
        path = folder / ExportFile(source, scenario.as_of).relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("\n".join(lines) + "\n")
        written.append(path)
    return written


def messages(file: ExportFile, text: str, topic_prefix: str = "") -> list[RawMessage]:
    out = []
    partition = int(file.day.strftime("%Y%m%d"))
    for offset, line in enumerate(line for line in text.splitlines() if line.strip()):
        item = json.loads(line)
        key = base64.b64decode(item["key"]) if item.get("key") is not None else None
        out.append(RawMessage(f"{topic_prefix}{file.source}", partition, offset, key, base64.b64decode(item["value"])))
    return out


# --- the platform's side: volume -> raw tables ----------------------------------------------------------

class _NoDLQ:
    """Bad lines are recorded in raw.dlq_log by the Sink; files have no DLQ topic to publish to."""

    def publish(self, record) -> None:
        pass

    def flush(self) -> None:
        pass


def load_files(wh, files: dict[str, str], *, topic_prefix: str = "", loaded_by: str = "", log=print) -> BatchStats:
    """Load {relative path: file text} through the Sink, skipping files already recorded as loaded."""
    from datetime import datetime, timezone

    wh.execute(LOADED_FILES_DDL)
    done = {row[0] for row in wh.execute("SELECT path FROM raw.loaded_files")}
    total = BatchStats()
    sink = Sink(wh, _NoDLQ(), topic_prefix)
    for relative in sorted(files):
        if relative in done:
            log(f"skip {relative}: already loaded")
            continue
        batch = messages(ExportFile.parse(relative), files[relative], topic_prefix)
        stats = sink.process(batch)
        total.add(stats)
        wh.execute("INSERT INTO raw.loaded_files (path, messages, rows_inserted, loaded_by, loaded_at) "
                   "VALUES (?, ?, ?, ?, ?)",
                   (relative, len(batch), stats.rows_inserted, loaded_by, datetime.now(timezone.utc)))
        log(f"loaded {relative}: {len(batch)} messages, {stats.rows_inserted} rows, {stats.rejected} rejected")
    return total


def _workspace(settings: Settings):
    from databricks.sdk import WorkspaceClient

    from recon.warehouse.databricks_client import FILES_SCOPES

    dbx = settings.databricks  # files scope only: this client copies files to the volume and nothing else
    return WorkspaceClient(host=f"https://{dbx.host}", client_id=dbx.loader.client_id,
                           client_secret=dbx.loader.client_secret, auth_type="oauth-m2m", scopes=FILES_SCOPES)


def upload(settings: Settings, folder: Path) -> list[str]:
    """Copy local export files into the client's volume. Never overwrites a file already there."""
    w, root = _workspace(settings), volume_root(settings.databricks.catalog)
    sent = []
    for path in sorted(folder.rglob("*.jsonl")):
        relative = ExportFile.parse(str(path.relative_to(folder))).relative
        with path.open("rb") as f:
            w.files.upload(f"{root}/{relative}", f, overwrite=False)
        sent.append(relative)
    return sent


def read_volume(settings: Settings) -> dict[str, str]:
    w, root = _workspace(settings), volume_root(settings.databricks.catalog)
    files = {}
    for source in SOURCE_TOPICS:
        try:
            entries = list(w.files.list_directory_contents(f"{root}/{source}"))
        except Exception:  # noqa: BLE001 - no files for this source yet
            continue
        for entry in entries:
            if entry.name.endswith(".jsonl"):
                relative = f"{source}/{entry.name}"
                files[relative] = w.files.download(f"{root}/{relative}").contents.read().decode()
    return files


def load_from_volume(wh, settings: Settings, log=print) -> BatchStats:
    """The loader's whole job for a files client: schema, stamp, FX rates, then every new file in the volume."""
    from recon.fx import read_fx_csv
    from recon.loader.schema import ensure_schema
    from recon.loader.sink import load_fx_rates
    from recon.tenancy import ensure_tenant

    ensure_schema(wh)
    ensure_tenant(wh, settings.tenant_id)
    if settings.fx_rates_path.exists():
        load_fx_rates(wh, read_fx_csv(settings.fx_rates_path))
    return load_files(wh, read_volume(settings), topic_prefix=settings.topic_prefix,
                      loaded_by=settings.databricks.loader.client_id, log=log)


def main(argv: list[str] | None = None) -> int:
    from dotenv import load_dotenv

    load_dotenv(".env")
    import os

    from recon.tenancy import load_secret_file

    load_secret_file(os.environ.get("TENANT_ID", "tallyline"), "loader")  # the loader's secret only
    parser = argparse.ArgumentParser(prog="python -m recon.landing")
    parser.add_argument("cmd", choices=["export", "upload", "load"])
    parser.add_argument("--dir", type=Path, help="local export folder (default: <data dir>/exports)")
    args = parser.parse_args(argv)
    settings = load_settings()
    folder = args.dir or settings.duckdb_path.parent / "exports"
    if args.cmd == "export":
        from recon.generator import build_scenario

        for path in export(build_scenario(settings.seed, settings.as_of), folder):
            print(f"wrote {path}")
        return 0
    if settings.warehouse_engine != "databricks" or settings.databricks is None:
        print("upload and load need WAREHOUSE_ENGINE=databricks and the DATABRICKS_* settings", file=sys.stderr)
        return 2
    if args.cmd == "upload":
        for relative in upload(settings, folder):
            print(f"uploaded {volume_root(settings.databricks.catalog)}/{relative}")
        return 0
    from recon.warehouse.databricks_client import DatabricksClient

    wh = DatabricksClient(settings.databricks, settings.databricks.loader)
    try:
        stats = load_from_volume(wh, settings)
    finally:
        wh.close()
    print(f"received={stats.received} valid={stats.valid} rows_inserted={stats.rows_inserted} rejected={stats.rejected}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
