"""search_knowledge (Slice 13): off by default, read-only, validated, identical in process and over MCP, and every
existing guardrail unchanged when it is on."""

from __future__ import annotations

import json

import pytest

from fakes import FakeModelClient, call, submit
from recon.config import load_settings
from recon.copilot.agent import AgentConfig, Copilot
from recon.copilot.backend import InProcessBackend, make_backend
from recon.copilot.tools import ReadOnlyWarehouse, ToolSession, tool_definitions
from recon.knowledge.index import FastEmbedder, KnowledgeBase, build_index
from recon.knowledge.retrieval_eval import QUERIES

SIX = ["get_exception", "get_processor_events", "get_bank_settlement", "get_ledger_entries", "get_related_refunds",
       "get_fx_rate"]


@pytest.fixture(scope="session")
def kb_path(tmp_path_factory):
    path = tmp_path_factory.mktemp("knowledge") / "knowledge.duckdb"
    build_index(path, FastEmbedder())
    return path


@pytest.fixture
def kb(kb_path):
    k = KnowledgeBase(kb_path)
    yield k
    k.close()


@pytest.fixture
def env(recon_db, tmp_path, kb_path):
    def make(**extra):
        return {"DUCKDB_PATH": str(recon_db[0]), "GROUND_TRUTH_PATH": str(recon_db[1]),
                "COPILOT_DB_PATH": str(tmp_path / "copilot.duckdb"), "KNOWLEDGE_DB_PATH": str(kb_path),
                "MCP_ACCESS_LOG": str(tmp_path / "mcp_access.jsonl"), "COPILOT_MCP_TIMEOUT_S": "30"} | extra
    return make


def test_off_by_default_the_agent_has_exactly_the_six_tools(env, wh):
    settings = load_settings(env())
    assert settings.copilot_knowledge is False
    backend = make_backend(settings, wh)
    assert [t["name"] for t in backend.list_tools()] == SIX
    assert [t["name"] for t in tool_definitions()] == SIX


def test_on_it_is_the_seventh_tool(env, wh):
    backend = make_backend(load_settings(env(COPILOT_KNOWLEDGE="true")), wh)
    try:
        assert [t["name"] for t in backend.list_tools()] == [*SIX, "search_knowledge"]
    finally:
        backend.close()


def test_it_returns_chunks_with_source_ids_and_scores(wh, kb):
    backend = InProcessBackend(wh, kb)
    result = backend.call_tool("search_knowledge", {"query": "the bank's chargeback debit is bigger than the dispute"})
    assert result.error is None and len(result.records) == 4
    first = result.records[0]
    assert set(first) == {"record_id", "source", "heading", "score", "text"}
    assert first["record_id"].startswith(("case:", "runbook:", "discovery:")) and 0 < first["score"] <= 1


@pytest.mark.parametrize("args, message", [
    ({"query": "hi"}, "at least 3"), ({"query": "x" * 301}, "at most 300"), ({"query": "refund", "k": 9}, "less than or equal"),
    ({"query": "refund", "sql": "DROP TABLE chunks"}, "Extra inputs"), ({}, "Field required")])
def test_arguments_are_validated(wh, kb, args, message):
    result = InProcessBackend(wh, kb).call_tool("search_knowledge", args)
    assert result.error and message in result.error


def test_the_tool_is_read_only(wh, kb, kb_path):
    """It runs one parameterised SELECT on a read-only, locked connection to its own file. A query that looks like
    SQL is only text to embed, and afterwards the index is byte-for-byte the same."""
    before = kb_path.read_bytes()
    backend = InProcessBackend(wh, kb)
    for q in ("'; DROP TABLE chunks; --", "DELETE FROM chunks", "ATTACH 'x.duckdb'; COPY chunks TO 'out.csv'"):
        assert backend.call_tool("search_knowledge", {"query": q}).error is None
    assert kb.con.execute("SELECT current_setting('access_mode')").fetchone()[0] == "read_only"
    assert kb.con.execute("SELECT count(*) FROM chunks").fetchone()[0] == kb.meta["chunks"]
    assert kb_path.read_bytes() == before


def test_the_knowledge_index_holds_no_warehouse_data_and_no_answers(kb):
    tables = {t for (t,) in kb.con.execute("SELECT table_name FROM information_schema.tables").fetchall()}
    assert tables == {"chunks", "index_meta"}


def test_knowledge_path_must_not_be_the_answers_or_the_warehouse(env, wh, recon_db):
    from recon.copilot.backend import open_knowledge

    for path in (recon_db[1], recon_db[0]):
        with pytest.raises(ValueError, match="must be the knowledge index"):
            open_knowledge(load_settings(env(COPILOT_KNOWLEDGE="true", KNOWLEDGE_DB_PATH=str(path))))


def test_mcp_and_in_process_outputs_are_identical(env, wh, kb):
    from recon.copilot.mcp_backend import McpBackend

    local = InProcessBackend(wh, kb)
    mcp = McpBackend(load_settings(env(COPILOT_KNOWLEDGE="true", COPILOT_TOOL_BACKEND="mcp")))
    mcp.start()
    try:
        assert mcp.list_tools() == local.list_tools()
        for q in QUERIES:
            for k in (1, 4):
                args = {"query": q.query, "k": k}
                assert mcp.call_tool("search_knowledge", args).to_json() == local.call_tool("search_knowledge", args).to_json()
        bad = {"query": "x"}
        assert mcp.call_tool("search_knowledge", bad).error == local.call_tool("search_knowledge", bad).error
    finally:
        mcp.close()


def test_the_server_logs_every_search(env, tmp_path):
    from recon.copilot.mcp_backend import McpBackend

    mcp = McpBackend(load_settings(env(COPILOT_KNOWLEDGE="true", COPILOT_TOOL_BACKEND="mcp")))
    mcp.start()
    try:
        mcp.call_tool("search_knowledge", {"query": "missing ledger journal"})
    finally:
        mcp.close()
    entries = [json.loads(line) for line in (tmp_path / "mcp_access.jsonl").read_text().splitlines()]
    [search] = [e for e in entries if e.get("tool") == "search_knowledge"]
    assert search["record_ids"] and all(r.startswith(("case:", "runbook:", "discovery:")) for r in search["record_ids"])


# --- the agent with the tool: citations checked, guardrails unchanged -------------------------------------


def _ids(backend, query):
    return [r["record_id"] for r in backend.call_tool("search_knowledge", {"query": query}).records]


def test_the_prompt_mentions_the_tool_only_when_it_is_offered(wh, kb, cases):
    case = cases["fee_mismatch"]
    off, on = FakeModelClient([]), FakeModelClient([])
    Copilot(off, wh).diagnose(case.exception_id)
    Copilot(on, None, backend=InProcessBackend(wh, kb)).diagnose(case.exception_id)
    assert "search_knowledge" not in off.requests[0]["system"] and "Leave sources empty" in off.requests[0]["system"]
    assert "search_knowledge" in on.requests[0]["system"] and "list those source IDs in sources" in on.requests[0]["system"]
    assert "search_knowledge" in [t["name"] for t in on.requests[0]["tools"]]


def fee_script(case, wh, sources, query="settlement short of gross minus fee"):
    charge = case.charge_ids[0]
    s = ToolSession(wh)
    fee = next(e["record_id"] for e in json.loads(s.call("get_processor_events", {"txn_id": charge}))["records"]
               if e["event_type"] == "fee")
    line = json.loads(s.call("get_bank_settlement", {"txn_id": charge}))["records"][0]["record_id"]
    return [call("search_knowledge", query=query), call("get_processor_events", txn_id=charge),
            call("get_bank_settlement", txn_id=charge),
            submit(root_cause="fee_mismatch", evidence=[fee, line], proposed_action="raise_fee_claim_with_processor",
                   confidence=0.9, needs_human_escalation=False, sources=sources, rationale="Short by more than the fee.")]


def test_cited_sources_must_have_been_returned(wh, kb, cases):
    case = cases["fee_mismatch"]
    backend = InProcessBackend(wh, kb)
    returned = _ids(backend, "settlement short of gross minus fee")
    ok = Copilot(FakeModelClient(fee_script(case, wh, returned[:2])), None, backend=backend).diagnose(case.exception_id)
    assert not ok.is_fallback and ok.diagnosis.sources == returned[:2]
    invented = [s for s in ("case:PC-001", "case:PC-002", "case:PC-033") if s not in returned][:1]
    script = fee_script(case, wh, invented)
    bad = Copilot(FakeModelClient(script + [script[-1]]), None, backend=backend).diagnose(case.exception_id)
    assert bad.is_fallback and any("search_knowledge did not return" in p for f in bad.validation_failures for p in f)


def test_a_source_id_is_never_evidence(wh, kb, cases):
    case = cases["fee_mismatch"]
    backend = InProcessBackend(wh, kb)
    [sid, *_] = _ids(backend, "settlement short of gross minus fee")
    script = [call("search_knowledge", query="settlement short of gross minus fee"),
              submit(root_cause="fee_mismatch", evidence=[sid], proposed_action="raise_fee_claim_with_processor",
                     confidence=0.9, needs_human_escalation=False, rationale="A past case says so.")]
    run = Copilot(FakeModelClient(script + [script[-1]]), None, backend=backend).diagnose(case.exception_id)
    assert run.is_fallback  # evidence must be warehouse records: the schema rejects a knowledge source


def test_searches_count_against_the_same_tool_budget(wh, kb, cases):
    case = cases["fee_mismatch"]
    script = [call("search_knowledge", query=f"question number {i}") for i in range(20)]
    run = Copilot(FakeModelClient(script), None, AgentConfig(max_tool_calls=8),
                  backend=InProcessBackend(wh, kb)).diagnose(case.exception_id)
    assert len(run.tool_calls) == 8 and run.is_fallback and run.caps_hit == ["tool_budget"]


def test_the_escalation_floor_still_fires_with_a_cited_precedent(wh, kb, cases):
    case = cases["ambiguous"]
    backend = InProcessBackend(wh, kb)
    sid = _ids(backend, "a deposit matching one charge")[0]
    line = case.exception_id.removeprefix("bank_line:") if case.exception_id.startswith("bank_line:") else None
    lookup = call("get_bank_settlement", txn_id=line) if line else call("get_exception", exception_id=case.exception_id)
    evidence = [line] if line else [case.exception_id]
    script = [call("search_knowledge", query="a deposit matching one charge"), lookup,
              submit(root_cause="orphan_bank_deposit", evidence=evidence, proposed_action="move_to_suspense",
                     confidence=0.95, needs_human_escalation=False, sources=[sid], rationale="Precedent says suspense.")]
    run = Copilot(FakeModelClient(script), None, backend=backend).diagnose(case.exception_id)
    assert run.policy_override["rule"] == "escalation_floor"
    assert run.diagnosis.proposed_action == "escalate_to_human" and run.diagnosis.sources == [sid]


def test_scores_record_searches_and_citations(wh, kb, recon_db, cases):
    from recon.evals.cases import load_cases
    from recon.evals.scoring import score

    eval_case = next(c for c in load_cases(recon_db[1], ReadOnlyWarehouse(recon_db[0]))[0]
                     if c.exception_id == cases["fee_mismatch"].exception_id)
    backend = InProcessBackend(wh, kb)
    returned = _ids(backend, "settlement short of gross minus fee")
    run = Copilot(FakeModelClient(fee_script(cases["fee_mismatch"], wh, returned[:1])), None,
                  backend=backend).diagnose(eval_case.exception_id)
    s = score(eval_case, run, model="m", mode="standard")
    assert s.knowledge_searches == 1 and s.sources == returned[:1] and s.fully_correct


def test_parity_mcp_covers_search_knowledge(env, tmp_path):
    """make parity-mcp with COPILOT_KNOWLEDGE on: every tool output, the 15 labelled searches included, and the
    whole diagnose --all flow are identical in process and over MCP."""
    from recon.mcp_parity import compare

    off = compare(load_settings(env()), tmp_path / "off", log=lambda _: None)
    on = compare(load_settings(env(COPILOT_KNOWLEDGE="true")), tmp_path / "on", log=lambda _: None)
    assert off["identical"] and on["identical"]
    assert on["tool_outputs"] == off["tool_outputs"] + len(QUERIES)
