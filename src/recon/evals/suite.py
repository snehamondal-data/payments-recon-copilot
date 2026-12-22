"""The repeated-run eval suite (Slice 13): every planted case the copilot sees, N times per config.

  python -m recon.evals suite --model claude-sonnet-5-5 --runs 5 --knowledge off --budget 8 --estimate
  python -m recon.evals suite --model claude-sonnet-5-5 --runs 5 --knowledge off --budget 8
  python -m recon.evals suite-report

Four case sets, 45 cases, each from its own warehouse and ground truth:
  standard     30  seed 42: 24 dev + 6 held-out (v1; these held-out results have been seen)
  two_problem   5  data/hard (1) and data/multi (4): two problems on one charge
  holdout_v2   10  data/holdout, seed 2031: written and committed before any run (evals/HOLDOUT_V2.md)

One results file per (config, run index), appended one line per case, so a run resumes without paying twice.
The budget is summed over this suite's own results folder only (evals/results/ab/), not the older results.
"""

from __future__ import annotations

import dataclasses
import json
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from recon.config import Settings
from recon.copilot.agent import AgentConfig, Copilot
from recon.copilot.backend import make_backend
from recon.copilot.model_client import AnthropicModelClient, ModelClient
from recon.copilot.store import CopilotStore
from recon.copilot.tools import ReadOnlyWarehouse, open_read_only
from recon.evals.cases import EvalCase, load_cases
from recon.evals.runner import load_scores
from recon.evals.scoring import CaseScore, score

RESULTS_DIR = Path("evals/results/ab")
AUDIT_DIR = Path("data/evals/ab")
SETS = ("standard", "two_problem", "holdout_v2")
SCENARIO_DIRS = {"two_problem": ("hard", "multi"), "holdout_v2": ("holdout",)}


@dataclass(frozen=True)
class CaseSource:
    """One warehouse and its answers, and the cases to run on it."""
    case_set: str
    warehouse: Path
    ground_truth: Path
    cases: tuple[EvalCase, ...]


def suite_label(model: str, mode: str, prompt_version: str, knowledge: bool, backend: str = "inprocess") -> str:
    return f"{model}__{mode}__{prompt_version}__kb-{'on' if knowledge else 'off'}" + ("__mcp" if backend == "mcp" else "")


def scenario_cases(case_set: str, scenario: str, data_root: Path = Path("data")) -> CaseSource:
    """The harder scenarios' cases (hard_expectations), each mapped to the one exception it is queued as."""
    from recon.copilot.contract import RootCause
    from recon.evals.hard import expectations, sql_classification

    root = data_root / scenario
    con = open_read_only(root / "warehouse.duckdb")
    cases = []
    try:
        for c in expectations(root / "ground_truth.duckdb"):
            if c["expected_reason_code"] is None:  # must not be an exception at all (split settlement)
                continue
            queued = sql_classification(con, c)["queued"]
            cases.append(EvalCase(
                case_id=c["case_id"], exception_type=c["exception_type"],
                expected_root_cause=RootCause(c["expected_reason_code"]), should_escalate=c["should_escalate"],
                held_out=case_set == "holdout_v2", exception_id=queued[0]["exception_id"] if queued else None,
                required_record_ids=tuple(c["required_record_ids"]), description=c["description"],
                case_set=case_set, expected_problems=tuple(c.get("expected_problems") or ())))
    finally:
        con.close()
    return CaseSource(case_set, root / "warehouse.duckdb", root / "ground_truth.duckdb", tuple(cases))


def case_sources(settings: Settings, data_root: Path = Path("data"), sets: tuple[str, ...] = SETS) -> list[CaseSource]:
    out = []
    if "standard" in sets:
        wh = ReadOnlyWarehouse(settings.duckdb_path, forbidden_paths=settings.agent_forbidden_paths())
        try:
            cases, _ = load_cases(settings.ground_truth_path, wh)
        finally:
            wh.close()
        out.append(CaseSource("standard", settings.duckdb_path, settings.ground_truth_path, tuple(cases)))
    for case_set in sets:
        for scenario in SCENARIO_DIRS.get(case_set, ()):
            out.append(scenario_cases(case_set, scenario, data_root))
    return out


def spent_usd(results_dir: Path) -> float:
    return sum(s.cost_usd for path in results_dir.glob("*.jsonl") for s in load_scores(path))


def run_suite(settings: Settings, *, model: str, runs: int, knowledge: bool, budget_usd: float,
              mode: str = "standard", results_dir: Path = RESULTS_DIR, audit_dir: Path = AUDIT_DIR,
              sources: list[CaseSource] | None = None, client_factory: Callable[[], ModelClient] | None = None,
              limit: int | None = None, log: Callable[[str], None] = print) -> dict[int, list[CaseScore]]:
    """Runs every case `runs` times. Same model, settings and limits in every run; only `knowledge` differs
    between the two arms of the A/B. Stops before a case if this folder's estimated spend reached the budget."""
    from recon.copilot.prompts import PROMPT_VERSION

    results_dir.mkdir(parents=True, exist_ok=True)
    audit_dir.mkdir(parents=True, exist_ok=True)
    sources = sources if sources is not None else case_sources(settings)
    backend_kind = settings.copilot_tool_backend
    name = suite_label(model, mode, PROMPT_VERSION, knowledge, backend_kind)
    out: dict[int, list[CaseScore]] = {}
    stopped = False
    for r in range(1, runs + 1):
        path = results_dir / f"{name}__r{r}.jsonl"
        done = {(s.case_set, s.case_id): s for s in load_scores(path)}
        for src in sources:
            if stopped:
                break
            todo = [c for c in src.cases if (c.case_set, c.case_id) not in done]
            if limit is not None:
                todo = todo[:max(0, limit - sum(1 for k in done if k[0] == src.case_set))]
            if not todo:
                continue
            run_settings = dataclasses.replace(
                settings, duckdb_path=src.warehouse, ground_truth_path=src.ground_truth,
                copilot_db_path=audit_dir / f"{name}__r{r}__{src.warehouse.parent.name}.duckdb",
                copilot_hide_reason_code=mode == "blind", copilot_knowledge=knowledge,
                mcp_access_log=audit_dir / f"{name}__r{r}__{src.warehouse.parent.name}.access.jsonl")
            warehouse = ReadOnlyWarehouse(src.warehouse, forbidden_paths=run_settings.agent_forbidden_paths(),
                                          hide_reason_code=mode == "blind")
            backend = make_backend(run_settings, warehouse)
            store = CopilotStore(run_settings.copilot_db_path)
            try:
                backend.start()
                client = client_factory() if client_factory else AnthropicModelClient(model, effort=settings.copilot_effort)
                copilot = Copilot(client, None, AgentConfig(
                    max_tool_calls=settings.copilot_max_tool_calls, timeout_s=settings.copilot_timeout_s,
                    escalation_floor=mode == "standard", company=settings.tenant_name), backend=backend)
                for case in todo:
                    spent = spent_usd(results_dir)
                    if spent >= budget_usd:
                        log(f"STOP: estimated spend ${spent:.2f} in {results_dir} reached the ${budget_usd:.2f} budget")
                        stopped = True
                        break
                    if case.exception_id is None:
                        s = score(case, None, model=model, mode=mode)
                    else:
                        run = copilot.diagnose(case.exception_id)
                        store.record_run(run)
                        s = score(case, run, model=model, mode=mode)
                    s.tool_backend, s.run_index = backend_kind, r
                    with path.open("a") as f:
                        f.write(json.dumps(s.to_dict()) + "\n")
                    done[(s.case_set, s.case_id)] = s
                    verdict = "OK " if s.fully_correct else ("UNSAFE" if s.unsafe else "miss")
                    log(f"[{name} r{r}] {verdict:<6} {s.case_set:<11} {s.case_id:<40} -> {s.predicted_root_cause} / "
                        f"{s.proposed_action}{'  FALLBACK' if s.is_fallback else ''}"
                        f"{'  CAP ' + ','.join(s.caps_hit) if s.caps_hit else ''}  ${s.cost_usd:.3f}")
            finally:
                backend.close()
                store.close()
                warehouse.close()
        out[r] = list(done.values())
        if stopped:
            break
    return out
