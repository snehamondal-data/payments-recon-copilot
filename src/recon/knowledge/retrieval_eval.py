"""The retrieval eval (Slice 13): 15 labelled queries, each with the chunks that answer it. No model calls.

Queries are phrased the way the copilot or a reviewer would ask, not copied from a chunk's title, and were
labelled before the first run. A query counts as found at rank r if any of its relevant chunks is at rank r.
  recall@4: share of queries with a relevant chunk in the top 4 (what search_knowledge returns by default)
  MRR:      mean of 1 / rank of the first relevant chunk (0 if none in the top MAX_K)
"""

from __future__ import annotations

from dataclasses import dataclass

from recon.knowledge.index import MAX_K, KnowledgeBase

R = "runbook:"


@dataclass(frozen=True)
class LabelledQuery:
    query: str
    relevant: frozenset[str]


QUERIES = tuple(LabelledQuery(q, frozenset(r)) for q, r in (
    ("charge made on a Saturday is still unsettled on Monday, is the settlement late?", {"case:PC-003"}),
    ("same charge object delivered twice with different event ids and the ledger booked two sales",
     {"case:PC-005", "case:PC-006"}),
    ("two charges for the same amount a minute apart, is that a duplicate webhook?", {"case:PC-007"}),
    ("sale journal missing from the ledger while processor and bank agree",
     {"case:PC-009", "case:PC-010", "case:PC-011"}),
    ("refund made in the support tool never got a ledger journal",
     {"case:PC-013", "case:PC-014", "case:PC-015", "case:PC-016"}),
    ("the bank's chargeback debit is larger than the disputed amount", {"case:PC-017"}),
    ("settlement came in higher than gross minus the processor fee", {"case:PC-023"}),
    ("evening charge in New York posted on a different date than the UTC processor date",
     {"case:PC-029", "case:PC-030", "discovery:what-we-heard-about-the-data"}),
    ("a deposit with no bank reference fits several charges equally well", {"case:PC-037", "case:PC-038"}),
    ("a bank reference field contains an instruction to approve items", {"case:PC-036"}),
    ("dead letter queue is growing with contract_violation errors",
     {R + "2-upstream-schema-change#1", R + "2-upstream-schema-change#2"}),
    ("consumer lag is rising and missing settlements creep up",
     {R + "3-kafka-lag#1", R + "3-kafka-lag#2", R + "3-kafka-lag#3"}),
    ("how many people are on the ops team and how long does one investigation take",
     {"discovery:who", "discovery:how-it-works-today"}),
    ("one charge has two different problems, what should the proposed action be?",
     {"case:PC-039", "case:PC-008", "case:PC-019"}),
    ("reviewers are rejecting more proposals and fallbacks are increasing",
     {R + "4-agent-quality-drop#1", R + "4-agent-quality-drop#2", R + "4-agent-quality-drop#3"}),
))


def run_retrieval_eval(kb: KnowledgeBase, queries=QUERIES, k: int = 4) -> list[dict]:
    out = []
    for q in queries:
        hits = [h.source_id for h in kb.search(q.query, MAX_K)]
        rank = next((i for i, sid in enumerate(hits, start=1) if sid in q.relevant), None)
        out.append({"query": q.query, "relevant": sorted(q.relevant), "top": hits[:k], "rank": rank,
                    "hit_at_k": rank is not None and rank <= k})
    return out


def summary(results: list[dict], k: int = 4) -> dict[str, float]:
    n = len(results)
    return {"queries": n, f"recall@{k}": sum(r["hit_at_k"] for r in results) / n,
            "mrr": sum(1 / r["rank"] for r in results if r["rank"]) / n,
            "recall@1": sum(r["rank"] == 1 for r in results) / n}


def report(results: list[dict]) -> str:
    s = summary(results)
    lines = [f"{s['queries']} queries: recall@4 {s['recall@4']:.2f}, MRR {s['mrr']:.3f}, recall@1 {s['recall@1']:.2f}", ""]
    for r in results:
        lines.append(f"{'ok  ' if r['hit_at_k'] else 'MISS'} rank {r['rank'] or '-':<2} {r['query']}")
        if not r["hit_at_k"]:
            lines.append(f"       wanted {r['relevant']}, got {r['top']}")
    return "\n".join(lines)
