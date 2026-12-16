"""The MCP server in its own container (Slice 10): HTTP, a shared token, and only the agent's key in reach.

The server runs here as a real subprocess on a free port, the way the container runs it, and the agent's
McpBackend connects to it over HTTP. Docker itself is not needed for these tests.
"""

import json
import os
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import date

import pytest

from recon.config import load_settings
from recon.copilot.backend import BackendUnavailable, InProcessBackend
from recon.copilot.mcp_backend import McpBackend
from recon.mcp_server import RefuseToStart, check_http_mode

TOKEN = "t" * 40
SIX = ["get_exception", "get_processor_events", "get_bank_settlement", "get_ledger_entries", "get_related_refunds",
       "get_fx_rate"]
SNOWFLAKE = {"WAREHOUSE_ENGINE": "snowflake", "SNOWFLAKE_ACCOUNT": "example", "MCP_AUTH_TOKEN": TOKEN}


# --- the start-up checks: alone with the agent key, and a real token ---------------------------------

def keys(tmp_path, *names):
    folder = tmp_path / "secrets"
    folder.mkdir(exist_ok=True)
    for name in names:
        (folder / name).write_text("not a real key")
    return folder


def test_it_refuses_a_missing_or_short_token():
    for token in ("", "short"):
        with pytest.raises(RefuseToStart, match="MCP_AUTH_TOKEN"):
            check_http_mode(load_settings(SNOWFLAKE | {"MCP_AUTH_TOKEN": token}))


def test_it_refuses_to_start_where_the_loader_key_is_readable(tmp_path):
    folder = keys(tmp_path, "recon_agent_rsa_key.p8", "recon_loader_rsa_key.p8")
    env = SNOWFLAKE | {"SNOWFLAKE_AGENT_KEY_PATH": str(folder / "recon_agent_rsa_key.p8"),
                       "SNOWFLAKE_LOADER_KEY_PATH": str(folder / "recon_loader_rsa_key.p8")}
    with pytest.raises(RefuseToStart, match="loader's private key is readable"):
        check_http_mode(load_settings(env))


def test_it_refuses_any_other_key_next_to_the_agent_key(tmp_path):
    folder = keys(tmp_path, "recon_agent_rsa_key.p8", "copy_of_something.p8")
    env = SNOWFLAKE | {"SNOWFLAKE_AGENT_KEY_PATH": str(folder / "recon_agent_rsa_key.p8"),
                       "SNOWFLAKE_LOADER_KEY_PATH": str(tmp_path / "not_mounted" / "recon_loader_rsa_key.p8")}
    with pytest.raises(RefuseToStart, match="other private keys"):
        check_http_mode(load_settings(env))


def test_it_starts_with_only_the_agent_key(tmp_path):
    folder = keys(tmp_path, "recon_agent_rsa_key.p8")
    env = SNOWFLAKE | {"SNOWFLAKE_AGENT_KEY_PATH": str(folder / "recon_agent_rsa_key.p8"),
                       "SNOWFLAKE_LOADER_KEY_PATH": str(tmp_path / "not_mounted" / "recon_loader_rsa_key.p8")}
    check_http_mode(load_settings(env))


def test_the_token_is_never_printed_with_the_settings():
    assert TOKEN not in repr(load_settings(SNOWFLAKE))


# --- a real server over HTTP ---------------------------------------------------------------------------

def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture
def http_server(recon_db, tmp_path):
    port = free_port()
    log = tmp_path / "mcp_access.jsonl"
    env = os.environ | {"DUCKDB_PATH": str(recon_db[0]), "GROUND_TRUTH_PATH": str(recon_db[1]),
                        "COPILOT_DB_PATH": str(tmp_path / "copilot.duckdb"), "MCP_ACCESS_LOG": str(log),
                        "MCP_AUTH_TOKEN": TOKEN, "WAREHOUSE_ENGINE": "duckdb"}
    proc = subprocess.Popen([sys.executable, "-m", "recon.mcp_server", "--http", "--port", str(port)], env=env,
                            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
    url = f"http://127.0.0.1:{port}"
    deadline = time.monotonic() + 30
    while True:
        try:
            urllib.request.urlopen(f"{url}/healthz", timeout=1)
            break
        except OSError:
            if proc.poll() is not None or time.monotonic() > deadline:
                proc.kill()
                pytest.fail(f"server did not start: {proc.stderr.read()}")
            time.sleep(0.2)
    yield url, log
    proc.terminate()
    proc.wait(timeout=10)


@pytest.fixture
def client_settings(recon_db, tmp_path):
    def make(url, **env):
        return load_settings({"DUCKDB_PATH": str(tmp_path / "unused.duckdb"), "GROUND_TRUTH_PATH": str(recon_db[1]),
                              "COPILOT_DB_PATH": str(tmp_path / "copilot.duckdb"), "COPILOT_TOOL_BACKEND": "mcp",
                              "COPILOT_MCP_TIMEOUT_S": "10", "MCP_URL": f"{url}/mcp", "MCP_AUTH_TOKEN": TOKEN} | env)
    return make


def test_requests_without_the_token_are_rejected(http_server):
    url, _ = http_server
    for headers in ({}, {"Authorization": "Bearer wrong-token"}):
        request = urllib.request.Request(f"{url}/mcp", data=b"{}", method="POST",
                                         headers={"Content-Type": "application/json"} | headers)
        with pytest.raises(urllib.error.HTTPError) as err:
            urllib.request.urlopen(request, timeout=5)
        assert err.value.code == 401


def test_the_agent_gets_the_same_six_tools_and_answers_over_http(http_server, client_settings, wh):
    url, log = http_server
    backend = McpBackend(client_settings(url))
    backend.start()
    try:
        assert [t["name"] for t in backend.list_tools()] == SIX
        local = InProcessBackend(wh)
        for row in wh.queue()[:5]:
            args = {"exception_id": row["exception_id"]}
            assert backend.call_tool("get_exception", args).records == local.call_tool("get_exception", args).records
        assert backend.as_of() == wh.as_of()
    finally:
        backend.close()
    calls = [json.loads(line) for line in log.read_text().splitlines() if "tool" in json.loads(line)]
    assert len(calls) == 5 and all(c["error"] is None and c["as_of"] is None for c in calls)
    started = json.loads(log.read_text().splitlines()[0])
    assert started["event"] == "server_started" and started["transport"] == "http"


def test_the_as_of_date_travels_in_a_header(http_server, client_settings):
    url, log = http_server
    day = date(2026, 10, 15)
    backend = McpBackend(client_settings(url, COPILOT_AS_OF=day.isoformat()))
    backend.start()
    try:
        assert backend.as_of() == day.isoformat()
        backend.call_tool("get_fx_rate", {"date": day.isoformat(), "currency": "EUR"})
    finally:
        backend.close()
    last = json.loads(log.read_text().splitlines()[-1])
    assert last["tool"] == "get_fx_rate" and last["as_of"] == day.isoformat()


def test_a_wrong_token_means_the_backend_is_unavailable_so_the_case_escalates(http_server, client_settings):
    url, _ = http_server
    backend = McpBackend(client_settings(url, MCP_AUTH_TOKEN="w" * 40))
    backend.start()
    try:
        with pytest.raises(BackendUnavailable, match="did not start"):
            backend.call_tool("get_exception", {"exception_id": "x"})
    finally:
        backend.close()


def test_mcp_url_without_a_token_is_a_configuration_error(client_settings):
    with pytest.raises(ValueError, match="MCP_AUTH_TOKEN"):
        McpBackend(client_settings("http://127.0.0.1:1", MCP_AUTH_TOKEN=""))
