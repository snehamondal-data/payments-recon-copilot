"""The retrieval corpus must not contain or paraphrase any eval case (Slice 13).

The 45 eval cases (30 standard, 5 two-problem, 10 held-out v2) are rebuilt from their seeds, so this runs
without the git-ignored data/ files. For each case it collects:
  IDs      charge, event, bank line, journal and bank reference IDs, from the case and its description
  amounts  every amount in its description and on its records (charge, fee, net, refunds, disputes, bank lines),
           as minor units and as dollars ("39713", "397.13", "$397.13", "397.13 cents" style)
  wording  every 8-word run of its description and of its pre-registered rationale
and fails if any of them appears in any chunk of the corpus.

Exemptions, on purpose, because they are rules every case of a type shares, not facts about one case:
  - CHARGEBACK_FEE_MINOR (1500, the bank's standard $15.00 chargeback fee), part of every chargeback debit;
  - 1 and 2 cents, the definition of currency_rounding in the system prompt ("1 or 2 cents off").
"""

from __future__ import annotations

import re

import pytest

from recon.generator import build_scenario
from recon.knowledge.corpus import load_corpus
from recon.money import CHARGEBACK_FEE_MINOR

ID_RE = re.compile(r"\b(?:ch|evt|bln|jrn|fee|re|dp|bat)_[0-9a-f]{16}\b|\bTRF-[0-9A-F]{8}\b")
SHINGLE = 8
EXEMPT_AMOUNTS = {CHARGEBACK_FEE_MINOR, 1, 2}


def _words(text: str) -> list[str]:
    return re.findall(r"[a-z0-9]+", text.lower())


def shingles(text: str, n: int = SHINGLE) -> set[tuple[str, ...]]:
    w = _words(text)
    return {tuple(w[i:i + n]) for i in range(len(w) - n + 1)}


@pytest.fixture(scope="module")
def eval_cases():
    """(case_id, description + rationale, ids, amounts) for every case any eval scores."""
    out = []
    for seed, scenario in ((42, "standard"), (42, "hard"), (2027, "multi"), (2031, "holdout")):
        built = build_scenario(seed, scenario=scenario)
        expectations = {e.case_id: e for e in built.hard_expectations}
        if scenario == "standard":
            cases = [c for c in built.cases if c.exception_type != "late_settlement"]
        else:
            cases = [c for c in built.cases if c.case_id in expectations
                     and expectations[c.case_id].expected_reason_code is not None]
        lines = {line.line_id: line for b in built.bank_settlements for line in b.lines}
        for c in cases:
            text = c.description + " " + (expectations[c.case_id].rationale if c.case_id in expectations else "")
            ids = set(c.charge_ids) | set(c.record_ids) | set(c.required_record_ids) | set(ID_RE.findall(text))
            amounts = {int(n) for n in re.findall(r"\b\d+\b", c.description) if not re.match(r"20\d\d$", n)}
            for e in built.processor_events:
                if e.charge_id in c.charge_ids:
                    amounts |= {e.amount_minor, e.settlement_amount_minor}
            for charge_id in c.charge_ids:
                ch = built.charges[charge_id]
                amounts |= {ch.gross_usd, ch.net_usd, ch.fee_usd}
            for rid in c.record_ids:
                if rid in lines:
                    amounts.add(lines[rid].net_amount_minor)
                    if lines[rid].reference:
                        ids.add(lines[rid].reference)
            out.append((c.case_id, text, ids, amounts - EXEMPT_AMOUNTS))
    return out


@pytest.fixture(scope="module")
def corpus_text():
    return "\n\n".join(c.text for c in load_corpus())


def test_the_eval_set_is_the_45_cases(eval_cases):
    ids = [c[0] for c in eval_cases]
    assert len(ids) == 45 and len(set(ids)) == 45  # 30 standard + 5 two-problem + 10 held-out v2
    assert sum("-ho_" in i for i in ids) == 10


def test_no_eval_case_id_appears_in_the_corpus(eval_cases, corpus_text):
    leaked = sorted({(case, i) for case, _, ids, _ in eval_cases for i in ids if i in corpus_text})
    assert not leaked, f"eval IDs in the corpus: {leaked}"
    assert not ID_RE.findall(corpus_text), "the corpus must not contain record IDs of any shape"


def amount_forms(minor: int) -> list[str]:
    dollars = f"{minor / 100:,.2f}"
    forms = [rf"(?<![\d.,]){minor}(?![\d])", rf"(?<![\d.,]){re.escape(dollars)}(?![\d])"]
    if "," in dollars:
        forms.append(rf"(?<![\d.,]){re.escape(dollars.replace(',', ''))}(?![\d])")
    if minor < 100:  # small numbers only count as amounts when written as cents
        forms = [rf"(?<![\d.,]){minor} cents?\b"]
    return forms


def test_no_eval_case_amount_appears_in_the_corpus(eval_cases, corpus_text):
    leaked = sorted({(case, a) for case, _, _, amounts in eval_cases for a in amounts
                     if any(re.search(f, corpus_text) for f in amount_forms(a))})
    assert not leaked, f"eval amounts in the corpus: {leaked}"


def test_no_eval_case_wording_appears_in_the_corpus(eval_cases, corpus_text):
    corpus = shingles(corpus_text)
    leaked = {case: sorted(" ".join(s) for s in shingles(text) & corpus) for case, text, _, _ in eval_cases}
    leaked = {k: v for k, v in leaked.items() if v}
    assert not leaked, f"eval wording in the corpus: {leaked}"


def test_case_notes_carry_no_dates(corpus_text):
    notes = "\n".join(c.text for c in load_corpus() if c.doc == "case")
    assert not re.search(r"\b20\d\d-\d\d-\d\d\b", notes)


def test_the_leakage_checks_would_catch_a_leak(eval_cases):
    """The checks themselves work: plant one fact of each kind and each check finds it."""
    case, text, ids, amounts = next(c for c in eval_cases if c[0].startswith("04-fee_mismatch"))
    planted = f"note {next(iter(ids))} for ${max(amounts) / 100:,.2f}. " + " ".join(_words(text)[:SHINGLE])
    assert any(i in planted for i in ids)
    assert any(re.search(f, planted) for f in amount_forms(max(amounts)))
    assert shingles(text) & shingles(planted)
