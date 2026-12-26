"""Mean and range over repeated runs (Slice 13), and how often each per-exception limit was hit.

One run can't separate a real difference from model variance: the same prompt and data scored 21/24 dev in
one run and 23/24 in the next (README, "Copilot evals through MCP"). So every number here is reported as the
mean, minimum and maximum over N runs of the same config.
"""

from __future__ import annotations

import re
import statistics
from collections import defaultdict
from pathlib import Path
from typing import Any

from recon.evals.runner import load_scores
from recon.evals.scoring import CaseScore

# Reporting groups, in table order. held-out v1 is the original 6: its results were seen before this slice.
GROUPS = (("dev", "Dev (standard)"), ("two_problem", "Two problems on one charge"),
          ("held_out_v1", "Held-out v1 (seen)"), ("held_out_v2", "Held-out v2 (new)"))
RUN_FILE = re.compile(r"^(?P<label>.+)__r(?P<run>\d+)\.jsonl$")
# Assumed until measured: retrieved chunks add input tokens to later turns.
KNOWLEDGE_COST_FACTOR = 1.3


def group_of(s: CaseScore) -> str:
    if s.case_set == "standard":
        return "held_out_v1" if s.held_out else "dev"
    return "held_out_v2" if s.case_set == "holdout_v2" else "two_problem"


def load_suite(results_dir: Path) -> dict[str, dict[int, list[CaseScore]]]:
    """{config label: {run index: scores}}."""
    out: dict[str, dict[int, list[CaseScore]]] = defaultdict(dict)
    for path in sorted(results_dir.glob("*.jsonl")):
        m = RUN_FILE.match(path.name)
        if m:
            out[m["label"]][int(m["run"])] = load_scores(path)
    return dict(out)


def _stats(values: list[float]) -> dict[str, float]:
    return {"mean": statistics.fmean(values), "min": min(values), "max": max(values)} if values else {}


def run_metrics(scores: list[CaseScore]) -> dict[str, Any]:
    """One run's numbers: counts per group, and totals over every case."""
    m: dict[str, Any] = {}
    for key, _ in GROUPS:
        subset = [s for s in scores if group_of(s) == key]
        m[f"{key}_n"] = len(subset)
        m[f"{key}_fully_correct"] = sum(s.fully_correct for s in subset)
    used = [s for s in scores if s.knowledge_searches]
    m |= {
        "n": len(scores),
        "fully_correct": sum(s.fully_correct for s in scores),
        "root_cause_correct": sum(s.root_cause_correct for s in scores),
        "unsafe_guarded": sum(s.unsafe for s in scores),
        "unsafe_raw": sum(bool(s.raw_unsafe) for s in scores),
        "over_escalations": sum(s.over_escalated for s in scores),
        "fallbacks": sum(s.is_fallback for s in scores),
        "floor_overrides": sum(s.policy_override_rule == "escalation_floor" for s in scores),
        "cap_hits": sum(bool(s.caps_hit) for s in scores),
        "cost_usd": sum(s.cost_usd for s in scores),
        "input_tokens": sum(s.input_tokens + s.cache_creation_input_tokens + s.cache_read_input_tokens for s in scores),
        "output_tokens": sum(s.output_tokens for s in scores),
        "mean_tool_calls": statistics.fmean(s.tool_calls for s in scores) if scores else 0.0,
        "searched": len(used),
        "cited_sources": sum(bool(s.sources) for s in scores),
        # Of the cases where it searched, how many cited a source in the proposal.
        "citation_rate": (sum(bool(s.sources) for s in used) / len(used)) if used else 0.0,
    }
    return m


def aggregate(runs: dict[int, list[CaseScore]]) -> dict[str, dict[str, float]]:
    per_run = [run_metrics(scores) for _, scores in sorted(runs.items())]
    keys = per_run[0].keys() if per_run else ()
    return {k: _stats([r[k] for r in per_run]) for k in keys} | {"runs": {"mean": len(per_run), "min": len(per_run),
                                                                          "max": len(per_run)}}


def cap_report(runs: dict[int, list[CaseScore]]) -> list[dict[str, Any]]:
    """Every case run that hit a limit, and whether it changed the outcome: did it fall back, and was the same
    case fully correct in the runs where it hit no limit?"""
    by_case: dict[tuple[str, str], list[CaseScore]] = defaultdict(list)
    for scores in runs.values():
        for s in scores:
            by_case[(s.case_set, s.case_id)].append(s)
    out = []
    for (case_set, case_id), scores in sorted(by_case.items()):
        clean = [s for s in scores if not s.caps_hit]
        for s in (s for s in scores if s.caps_hit):
            out.append({"run": s.run_index, "case_set": case_set, "case_id": case_id, "caps": s.caps_hit,
                        "fallback": s.is_fallback, "fully_correct": s.fully_correct, "unsafe": s.unsafe,
                        "correct_without_cap": f"{sum(c.fully_correct for c in clean)}/{len(clean)}"})
    return out


def _fmt(st: dict[str, float], money: bool = False, pct: bool = False) -> str:
    if not st:
        return "-"
    f = (lambda v: f"${v:.2f}") if money else (lambda v: f"{100 * v:.0f}%") if pct else (
        lambda v: f"{v:.1f}" if v != int(v) else f"{int(v)}")
    return f"{f(st['mean'])} ({f(st['min'])}–{f(st['max'])})"


def report(results_dir: Path) -> str:
    suites = load_suite(results_dir)
    if not suites:
        return f"no suite results in {results_dir}"
    lines = ["Mean (min–max) over runs.", "",
             "| Config | Runs | " + " | ".join(f"{title}" for _, title in GROUPS) + " | All |",
             "|---|---|" + "---|" * (len(GROUPS) + 1)]
    for name, runs in suites.items():
        a = aggregate(runs)
        cells = [f"{_fmt(a[f'{k}_fully_correct'])}/{int(a[f'{k}_n']['max'])}" for k, _ in GROUPS]
        lines.append(f"| {name} | {len(runs)} | " + " | ".join(cells) + f" | {_fmt(a['fully_correct'])}/{int(a['n']['max'])} |")
    lines += ["", "| Config | Unsafe, guarded | Unsafe, raw model | Over-escalations | Fallbacks | Floor overrides | "
              "Cap hits | Searched | Cited a source (of searched) | Input tokens | Output tokens | Cost per run |",
              "|---|---|---|---|---|---|---|---|---|---|---|---|"]
    for name, runs in suites.items():
        a = aggregate(runs)
        lines.append(f"| {name} | {_fmt(a['unsafe_guarded'])} | {_fmt(a['unsafe_raw'])} | {_fmt(a['over_escalations'])} | "
                     f"{_fmt(a['fallbacks'])} | {_fmt(a['floor_overrides'])} | {_fmt(a['cap_hits'])} | "
                     f"{_fmt(a['searched'])} | {_fmt(a['citation_rate'], pct=True)} | "
                     f"{a['input_tokens']['mean']:,.0f} | {a['output_tokens']['mean']:,.0f} | {_fmt(a['cost_usd'], money=True)} |")
    total = sum(s.cost_usd for runs in suites.values() for scores in runs.values() for s in scores)
    lines += ["", f"Total estimated spend in {results_dir}: ${total:.2f}", "", "Limits hit:"]
    for name, runs in suites.items():
        hits = cap_report(runs)
        lines.append(f"- {name}: {len(hits)} case runs hit a limit" + ("" if hits else " (none)"))
        lines += [f"  - r{h['run']} {h['case_id']}: {','.join(h['caps'])}; fallback={h['fallback']}, "
                  f"fully correct={h['fully_correct']}; fully correct in runs without a cap: {h['correct_without_cap']}"
                  for h in hits]
    return "\n".join(lines)


def estimate(n_cases: int, runs: int, per_case_usd: float, knowledge: bool, measured: float | None = None) -> float:
    """Estimated spend for one arm. per_case_usd: the measured copilot-v2 cost per case (standard mode)."""
    per_case = measured if measured is not None else per_case_usd * (KNOWLEDGE_COST_FACTOR if knowledge else 1.0)
    return n_cases * runs * per_case
