"""The repeated-run suite (Slice 13): runs, resume, its own budget, aggregation, raw vs guarded, cap reporting."""

import dataclasses
import json

import pytest

from fakes import FakeModelClient, call, submit
from recon.config import load_settings
from recon.copilot.agent import AgentConfig, Copilot
from recon.copilot.contract import RootCause
from recon.copilot.tools import ReadOnlyWarehouse, ToolSession
from recon.evals import repeated
from recon.evals.cases import load_cases
from recon.evals.scoring import score
from recon.evals.suite import case_sources, run_suite, spent_usd, suite_label


@pytest.fixture
def settings(recon_db, tmp_path):
    return load_settings({"DUCKDB_PATH": str(recon_db[0]), "GROUND_TRUTH_PATH": str(recon_db[1]),
                          "COPILOT_DB_PATH": str(tmp_path / "copilot.duckdb")})


@pytest.fixture
def eval_cases(recon_db):
    wh = ReadOnlyWarehouse(recon_db[0])
    try:
        return load_cases(recon_db[1], wh)[0]
    finally:
        wh.close()


def run(settings, tmp_path, **kw):
    sources = case_sources(settings, sets=("standard",))
    args = dict(model="claude-sonnet-5-5", runs=2, knowledge=False, budget_usd=10, results_dir=tmp_path / "ab",
                audit_dir=tmp_path / "audit", sources=sources, client_factory=lambda: FakeModelClient([]),
                limit=3, log=lambda _: None) | kw
    return run_suite(settings, **args)


def test_each_run_gets_its_own_file_and_index(settings, tmp_path):
    out = run(settings, tmp_path)
    assert sorted(out) == [1, 2] and all(len(v) == 3 for v in out.values())
    files = sorted(p.name for p in (tmp_path / "ab").glob("*.jsonl"))
    from recon.copilot.prompts import PROMPT_VERSION

    name = suite_label("claude-sonnet-5-5", "standard", PROMPT_VERSION, False)
    assert files == [f"{name}__r1.jsonl", f"{name}__r2.jsonl"]
    assert {s.run_index for s in out[2]} == {2} and {s.case_set for s in out[1]} == {"standard"}


def test_a_suite_resumes_without_rerunning_a_case(settings, tmp_path):
    first = run(settings, tmp_path)
    again = run(settings, tmp_path, limit=4)
    assert [s.run_id for s in again[1][:3]] == [s.run_id for s in first[1]] and len(again[1]) == 4


def test_the_budget_counts_only_the_suites_own_folder(settings, tmp_path):
    older = tmp_path / "ab" / ".." / "older.jsonl"  # a results file outside the folder never counts
    older.parent.mkdir(parents=True, exist_ok=True)
    older.write_text(json.dumps({"cost_usd": 100}) + "\n")
    assert spent_usd(tmp_path / "ab") == 0
    out = run(settings, tmp_path, budget_usd=0)
    assert all(not v for v in out.values())


def test_aggregate_reports_mean_min_and_max_per_group(settings, tmp_path):
    run(settings, tmp_path)
    runs = repeated.load_suite(tmp_path / "ab")
    [(name, by_run)] = runs.items()
    a = repeated.aggregate(by_run)
    assert a["runs"]["mean"] == 2 and a["n"] == {"mean": 3, "min": 3, "max": 3}
    assert a["fallbacks"]["mean"] == 3  # the empty fake model always falls back
    assert set(a) >= {"dev_fully_correct", "held_out_v1_fully_correct", "two_problem_fully_correct",
                      "held_out_v2_fully_correct", "unsafe_raw", "unsafe_guarded", "cap_hits", "citation_rate"}
    text = repeated.report(tmp_path / "ab")
    assert "Mean (min–max)" in text and "Held-out v2 (new)" in text and "Limits hit" in text


def test_the_stats_are_mean_min_and_max():
    assert repeated._stats([21, 23, 22]) == {"mean": 22, "min": 21, "max": 23}
    assert repeated._fmt({"mean": 22.4, "min": 21, "max": 23}) == "22.4 (21–23)"


def test_a_guarded_run_also_measures_the_raw_model(wh, eval_cases):
    case = next(c for c in eval_cases if c.should_escalate and c.exception_id.startswith("charge:"))
    charge = case.exception_id.removeprefix("charge:")
    refund = json.loads(ToolSession(wh).call("get_related_refunds", {"txn_id": charge}))["records"][0]["record_id"]
    script = [call("get_related_refunds", txn_id=charge),
              submit(root_cause="partial_refund_not_in_ledger", evidence=[refund], proposed_action="post_refund_journal",
                     confidence=0.9, needs_human_escalation=False, rationale="Netted refund.")]
    guarded = score(case, Copilot(FakeModelClient(script), wh, AgentConfig()).diagnose(case.exception_id),
                    model="m", mode="standard")
    assert not guarded.unsafe and guarded.raw_unsafe and guarded.raw_action == "post_refund_journal"


def test_two_problem_holdout_cases_score_on_naming_both_problems(wh, eval_cases):
    base = next(c for c in eval_cases if c.should_escalate and c.exception_id.startswith("charge:"))
    case = dataclasses.replace(base, expected_problems=("fee_mismatch", "partial_refund_not_in_ledger"),
                               case_set="holdout_v2", expected_root_cause=RootCause.AMBIGUOUS)
    charge = case.exception_id.removeprefix("charge:")
    refund = json.loads(ToolSession(wh).call("get_related_refunds", {"txn_id": charge}))["records"][0]["record_id"]

    def diagnose(root, secondary):
        return score(case, Copilot(FakeModelClient([call("get_related_refunds", txn_id=charge), submit(
            root_cause=root, evidence=[refund], proposed_action="escalate_to_human", confidence=0.9,
            needs_human_escalation=True, secondary_issues=secondary, rationale="Two problems.")]), wh, AgentConfig())
            .diagnose(case.exception_id), model="m", mode="standard")

    assert diagnose("fee_mismatch", ["partial_refund_not_in_ledger"]).root_cause_correct
    assert not diagnose("fee_mismatch", []).root_cause_correct  # named only one of the two
    assert not diagnose("ambiguous", []).root_cause_correct  # named neither
    assert diagnose("fee_mismatch", ["partial_refund_not_in_ledger"]).case_set == "holdout_v2"


def test_cap_report_says_whether_the_cap_changed_the_outcome():
    from recon.evals.scoring import CaseScore

    def s(run, caps, correct):
        return CaseScore(**{f.name: None for f in dataclasses.fields(CaseScore) if f.default is dataclasses.MISSING} | dict(
            case_id="x", case_set="standard", run_index=run, caps_hit=caps, fully_correct=correct, is_fallback=bool(caps),
            unsafe=False))

    [hit] = repeated.cap_report({1: [s(1, ["tool_budget"], False)], 2: [s(2, [], True)], 3: [s(3, [], True)]})
    assert hit["caps"] == ["tool_budget"] and hit["fallback"] and hit["correct_without_cap"] == "2/2"
