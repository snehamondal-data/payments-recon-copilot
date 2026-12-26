"""The retrieval corpus, the index and search (Slice 13)."""

from __future__ import annotations

import re
from collections import Counter

import duckdb
import pytest

from recon.copilot.contract import RootCause
from recon.knowledge.corpus import MAX_WORDS, SOURCE_ID_PATTERN, chunk_document, corpus_hash, load_corpus
from recon.knowledge.index import FastEmbedder, HashingEmbedder, KnowledgeBase, build_index

# --- chunking ------------------------------------------------------------------------------------------


def test_the_corpus_is_the_runbook_the_discovery_notes_and_40_case_notes():
    chunks = load_corpus()
    docs = Counter(c.doc for c in chunks)
    assert set(docs) == {"runbook", "discovery", "case"} and docs["case"] == 40
    assert all(re.match(SOURCE_ID_PATTERN, c.source_id) for c in chunks)
    assert len({c.source_id for c in chunks}) == len(chunks)


def test_case_notes_cover_every_reason_code_evenly():
    notes = [c for c in load_corpus() if c.doc == "case"]
    codes = Counter(c.heading.split(" · ")[1] for c in notes)
    assert codes == {rc.value: 4 for rc in RootCause}
    for c in notes:
        for part in ("**Symptom:**", "**Root cause:**", "**Resolution:**", "**Reason code:**"):
            assert part in c.text, (c.source_id, part)


def test_chunking_is_deterministic_and_bounded():
    assert corpus_hash(load_corpus()) == corpus_hash(load_corpus())
    for c in load_corpus():
        body = c.text.split("\n\n", 1)[1]
        assert c.text.startswith(("Runbook > ", "Discovery: ", "Past resolved case "))
        # a chunk may only exceed the limit when one paragraph, table or code block is longer on its own
        assert len(body.split()) <= MAX_WORDS + 40 or "\n\n" not in body


def test_chunking_splits_at_headings_and_keeps_blocks_whole():
    doc = "# Title\n\nintro words here.\n\n## A b\n\n" + "\n\n".join(f"para {i} " + "w " * 60 for i in range(4)) + \
          "\n\n## C\n\n| x | y |\n|---|---|\n| 1 | 2 |\n\n```bash\necho one\n\necho two\n```\n"
    chunks = chunk_document("runbook", doc, max_words=130)
    assert [c.source_id for c in chunks] == ["runbook:intro", "runbook:a-b#1", "runbook:a-b#2", "runbook:c"]
    assert "| 1 | 2 |" in chunks[-1].text and "echo one\n\necho two" in chunks[-1].text
    assert all(c.text.startswith("Title > ") for c in chunks)


# --- index and search ----------------------------------------------------------------------------------


@pytest.fixture(scope="module")
def hashing_kb(tmp_path_factory):
    path = tmp_path_factory.mktemp("kb") / "knowledge.duckdb"
    build_index(path, HashingEmbedder())
    kb = KnowledgeBase(path, HashingEmbedder())
    yield kb
    kb.close()


def test_search_is_deterministic_and_ordered(hashing_kb):
    first = hashing_kb.search("chargeback debit with the bank fee", 6)
    assert first == hashing_kb.search("chargeback debit with the bank fee", 6)
    assert [(-h.score, h.source_id) for h in first] == sorted((-h.score, h.source_id) for h in first)
    assert all(h.score == round(h.score, 4) for h in first)


def test_k_is_clamped(hashing_kb):
    assert len(hashing_kb.search("refund", 0)) == 1 and len(hashing_kb.search("refund", 100)) == 8


def test_the_index_refuses_another_embedder(tmp_path):
    build_index(tmp_path / "kb.duckdb", HashingEmbedder())
    with pytest.raises(ValueError, match="built with test-hashing"):
        KnowledgeBase(tmp_path / "kb.duckdb", FastEmbedder())


def test_a_missing_index_is_a_clear_error(tmp_path):
    with pytest.raises(FileNotFoundError, match="python -m recon.knowledge build"):
        KnowledgeBase(tmp_path / "none.duckdb", HashingEmbedder())


def test_the_knowledge_base_is_opened_read_only(hashing_kb):
    with pytest.raises(duckdb.Error):
        hashing_kb.con.execute("DELETE FROM chunks")
    with pytest.raises(duckdb.Error):
        hashing_kb.con.execute("SET enable_external_access = true")


# --- the real model (local, downloaded once into data/models; CI caches it) ----------------------------


@pytest.fixture(scope="module")
def real_kb(tmp_path_factory):
    path = tmp_path_factory.mktemp("kb-real") / "knowledge.duckdb"
    meta = build_index(path, FastEmbedder())
    kb = KnowledgeBase(path)
    yield kb, meta
    kb.close()


def test_real_retrieval_is_deterministic_across_index_builds(real_kb, tmp_path):
    kb, meta = real_kb
    assert meta["model"] == "sentence-transformers/all-MiniLM-L6-v2" and meta["dimensions"] == 384
    build_index(tmp_path / "again.duckdb", FastEmbedder())
    again = KnowledgeBase(tmp_path / "again.duckdb")
    try:
        for q in ("the bank's chargeback debit is larger than the disputed amount", "dead letter queue is growing"):
            assert kb.search(q, 4) == again.search(q, 4)
    finally:
        again.close()


def test_real_retrieval_meets_the_recorded_eval(real_kb):
    """The retrieval eval as recorded in RESULTS_RAG.md: recall@4 14/15 and MRR 0.826. A drop means the corpus,
    the chunking or the model changed."""
    from recon.knowledge.retrieval_eval import run_retrieval_eval, summary

    s = summary(run_retrieval_eval(real_kb[0]))
    assert s["queries"] == 15 and s["recall@4"] >= 14 / 15 and s["mrr"] >= 0.82
