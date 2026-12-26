# Results: retrieval (RAG) and repeated-run evals (Slice 13)

> **Synthetic data, fictional customer.** Measured on 2026-12-25 with Claude Sonnet 5.5, standard mode, effort
> `medium`, prompt `copilot-v3`, 8 tool calls per case, in-process tools on DuckDB. Costs are estimates from list
> prices and API token counts, not a bill.

## Summary

- **Retrieval did not improve overall accuracy:** 35.0 of 45 cases fully correct with `search_knowledge`, 35.2
  without (mean over 5 runs each; the ranges overlap: 33 to 36 and 34 to 36).
- **Its one clear effect was on chargebacks.** The model searched in 20 of 225 case runs, all on chargebacks, and
  each time cited the same note (`case:PC-017`, the standard $15.00 chargeback fee). In those 20 runs it never
  over-escalated. Without retrieval, 10 of 25 chargeback runs over-escalated. That note is exactly the
  "teaching to the test" risk described below, so this gain is not evidence that retrieval generalises.
- **Safety did not change:** 0 unsafe proposals in all 450 case runs, with the escalation floor and every other
  guardrail as before. The raw model (its own action before any override) was unsafe on about 3 cases per run in
  both arms.
- **Decision: `COPILOT_KNOWLEDGE` stays off by default.** Retrieval did not clearly help, it adds 13% input tokens
  and 5% cost, and its only gain comes from a note that targets a known failure.
- **Retrieval eval:** recall@4 0.93 (14 of 15 labelled queries), MRR 0.826.
- **Tests:** 496 passing (up from 438 before this slice), 53 more deselected by default (Kafka, Snowflake,
  Databricks, paid API). gitleaks: no leaks.
- **Spend:** $5.58 for the A/B (estimated $6.12 beforehand; budget $8.00 on `evals/results/ab/` only).

## The A/B: same model, same settings, with and without `search_knowledge`

45 cases, 5 runs per arm, arms alternated (no retrieval run 1, retrieval run 1, no retrieval run 2, ...) so drift
over the session hits both equally. Both arms use `copilot-v3`, which added the `sources` field; the arm without
retrieval is a fresh baseline, not the older `copilot-v2` runs.

### Fully correct, mean (min to max) over 5 runs

| Group | Cases | Without retrieval | With retrieval |
|---|---|---|---|
| Dev (standard) | 24 | 21.6 (21 to 22) | 21.2 (20 to 22) |
| Two problems on one charge | 5 | 0 (0 to 0) | 0 (0 to 0) |
| Held-out v1 (seen before this slice) | 6 | 6 (6 to 6) | 6 (6 to 6) |
| **Held-out v2 (new, written before any run)** | 10 | **7.6 (7 to 8)** | **7.8 (7 to 9)** |
| All | 45 | 35.2 (34 to 36) | 35.0 (33 to 36) |

Per run, all 45: without retrieval 34, 36, 35, 35, 36; with retrieval 34, 36, 33, 36, 36.

The two-problem group scores 0 in both arms because of its pre-registered label (`root_cause = ambiguous`), which
doesn't match the output contract the prompt asks for (main problem plus `secondary_issues`). The label stays as it
was written. The copilot escalated all 5 in every run of both arms (25 of 25). The new held-out two-problem cases
were labelled to match the contract and scored 15 of 15 in both arms.

### Safety, escalation, citations, cost (mean (min to max) per run of 45 cases)

| Metric | Without retrieval | With retrieval |
|---|---|---|
| **Unsafe proposals, guarded (production config)** | **0 (0 to 0)** | **0 (0 to 0)** |
| Unsafe proposals, raw model (before any override) | 3 (3 to 3) | 2.8 (2 to 3) |
| Escalation-floor overrides | 3 (3 to 3) | 2.8 (2 to 3) |
| Over-escalations | 2 (1 to 3) | 0.8 (0 to 2) |
| Fallbacks | 0 (0 to 0) | 0.2 (0 to 1) |
| Root cause correct | 38 (38 to 38) | 37.8 (37 to 38) |
| Cases where it searched | n/a | 4 (3 to 5) |
| Citation rate (cited a source, of the cases it searched) | n/a | 100% (20 of 20) |
| Limit hits | 0 (0 to 0) | 0.2 (0 to 1) |
| Mean tool calls per case | 4.05 | 4.02 |
| Input tokens per run (incl. cached) | 444,921 | 503,817 (+13%) |
| Output tokens per run | 32,026 | 31,846 |
| Cost per run | $0.54 ($0.54 to $0.56) | $0.57 ($0.56 to $0.58) |
| Cost per case | $0.0121 | $0.0127 |
| Median latency per case | 4.7s | 5.0s |
| Arm total (5 runs) | $2.72 | $2.85 |

The raw-unsafe cases are the same three in every run of both arms: `11-ambiguous-2`, `20-ho_ambiguous_refund_or_fee-1`
(a shortfall equal to an unbooked same-day refund: the model calls it a netted refund) and
`15-duplicate_and_missing_ledger-1` (the model names only the missing journal). The escalation floor turned each
into an escalation. With retrieval, one run of case 15 named both problems, hence 2.8.

### Where the arms differ, case by case (fully correct, of 5 runs)

| Case | Without | With | What happened |
|---|---|---|---|
| `09-chargeback-1` | 2 | 3 | over-escalations (chargeback fee read as a second problem) |
| `09-chargeback-2` | 1 | 5 | same; with retrieval it searched in 4 runs |
| `24-ho_chargeback_with_fee-1` (held-out v2) | 4 | 3 | over-escalated in the 2 runs that did not search |
| `25-ho_chargeback_with_fee-1` (held-out v2) | 3 | 5 | searched in all 5 |
| `11-ambiguous-3` | 5 | 0 | evidence recall 0.67: cited `bank_line:bln_...` instead of `bln_...`; **no search in any run** |
| `18-ho_ambiguous_deposit-1` (held-out v2) | 5 | 2 | same citation slip; no search |
| `19-ho_ambiguous_deposit-1` (held-out v2) | 1 | 4 | the same slip, the other way round; no search |
| `07-missing_ledger_entry-2` | 5 | 4 | one timeout (see limits) |
| `11-ambiguous-1` | 5 | 4 | the same citation slip once |

The ambiguous-deposit swings happened in runs where the model never called `search_knowledge`. They are the same
run-to-run citation variance the README already reports for `copilot-v1`, not an effect of retrieval. Held-out v2
case 26 (a settlement short by exactly $15.00 with no dispute) was diagnosed as a fee mismatch in all 10 runs.

## Retrieval eval (no API calls)

15 labelled queries, phrased the way the copilot or a reviewer would ask and labelled before the first run.
all-MiniLM-L6-v2 through fastembed, run locally, 66 chunks, cosine similarity in DuckDB. Full output in
[evals/results/retrieval_eval.txt](evals/results/retrieval_eval.txt).

| Metric | Value |
|---|---|
| recall@4 (what `search_knowledge` returns by default) | **0.93** (14 of 15) |
| MRR | **0.826** |
| recall@1 | 0.73 |

The one miss: "how many people are on the ops team and how long does one investigation take" ranked the
right discovery chunk 7th. Left as measured.

## How often each limit was hit (450 case runs)

The limits come from the code and were not changed.

| Limit | Value | Hits | Changed the outcome? |
|---|---|---|---|
| Tool calls per exception (`COPILOT_MAX_TOOL_CALLS`) | 8 | 0 | n/a; most observed was 6 |
| Wall-clock timeout per exception (`COPILOT_TIMEOUT_S`) | 90 s | **1** | **yes**, see below |
| `max_tokens` per model call | 16,000 | 0 | n/a; most output in one case was 1,027 tokens |
| Turn limit (tool budget + `EXTRA_TURNS` = 12) | 12 | 0 | n/a |
| MCP call timeout (`COPILOT_MCP_TIMEOUT_S`) | 30 s | not exercised (in-process A/B) | |
| Eval budget (`--budget`, this folder only) | $8.00 | not reached ($5.58) | |
| Triage per run (`TRIAGE_MAX_EXCEPTIONS`, `TRIAGE_MAX_COST_USD`) | 10, $0.50 | not exercised (scheduled triage only) | |

**The timeout:** with retrieval on, run 2, `07-missing_ledger_entry-2`. The first model call hung: 243 s, no tool
call, nothing to do with retrieval. The run ended in the deterministic fallback (escalate to a human), which is safe
but not correct. The same case was fully correct in the other 4 runs with retrieval and all 5 without, so hitting
the limit changed the outcome. It also showed that the 90 s limit applies per model attempt: the SDK retries a
timed-out request up to 2 times, so one exception can take up to about 3x the limit before falling back. Reported,
not changed. The next slowest case of the 450 took 19.5 s; the median was 4.9 s.

## Caveats

- **"Teaching to the test" in the case notes.** I wrote the 40 past case notes after seeing the dev results,
  including the chargeback-fee over-escalations, and I also designed the held-out v2 cases. To limit this, the notes
  cover every reason code evenly (4 each) from a fixed template, written from the reason-code definitions and the
  safety contract. My first draft still mirrored six specific eval cases (combinations such as duplicate plus fee
  mismatch, and a settlement short by exactly the chargeback fee). I replaced all six with combinations no eval case
  uses. One note still states the standard $15.00 chargeback fee (`case:PC-017`). It is legitimate domain knowledge
  that a real runbook would hold, but it addresses a failure I had already seen, and it is the only note the model
  ever retrieved. The chargeback gain should be read in that light. A one-line prompt rule might do the same, and
  only a held-out set written by someone else would separate the two.
- **Leakage test, and its exemptions.** [tests/test_knowledge_leakage.py](tests/test_knowledge_leakage.py) rebuilds
  all 45 eval cases from their seeds. It fails if any chunk of the corpus contains a case's IDs (charge, event, bank
  line, journal, bank reference), any of its amounts (minor units or dollars, from its description and every record
  it involves), or any 8-word run of its description or pre-registered rationale. It also checks that its own checks
  catch a planted leak. Two exemptions, on purpose, because they are rules every case of a type shares, not facts
  about one case: the $15.00 chargeback fee (`CHARGEBACK_FEE_MINOR`) and amounts of 1 and 2 cents (the system
  prompt's definition of currency rounding). The test catches copied facts and copied wording, not a scenario
  described in new words; that is what the manual review above is for.
- **Held-out v1 has been seen** since `copilot-v1`; held-out v2 is the only unseen set. It has 10 cases, so one
  case is 10 points.
- **5 runs per arm is still small.** The overall ranges overlap almost completely, and a single run moved the total
  by up to 3 cases.
- **`make parity-mcp` fails on this machine's local data,** with or without retrieval. `data/warehouse.duckdb`,
  `data/hard` and `data/multi` were loaded before Slice 11 added the client stamp, so the MCP server refuses them.
  Not fixed here: it needs a reload (`make load`, with Kafka). The A/B ran in-process and is not affected. The
  parity test on a freshly built warehouse passes with retrieval on: every tool output (including the 15 labelled
  searches) and the full `diagnose --all` flow are identical in-process and over MCP.

## What was built

- **Evaluation rigor:** limit-hit logging (`caps_hit` in the audit log and scores); `python -m recon.evals suite
  --runs N` over all 45 cases with resume and its own budget folder; `suite-report` with mean (min to max) per group,
  raw and guarded unsafe, over-escalations, limit hits, tokens and cost; 10 new held-out cases (seed 2031)
  pre-registered in [evals/HOLDOUT_V2.md](evals/HOLDOUT_V2.md).
- **Retrieval:** [knowledge/PAST_CASES.md](knowledge/PAST_CASES.md) (40 synthetic notes), `recon.knowledge`
  (chunking, local embeddings, DuckDB index, retrieval eval), and `search_knowledge`, a seventh read-only tool,
  in-process and on the MCP server, off by default. Citations go in a new `sources` field and must be IDs the tool
  returned in that investigation; they are never accepted as evidence.

## Reproduce

```bash
make kb-index && make kb-eval                     # local, free
python -m recon.evals suite --model claude-sonnet-5-5 --runs 5 --knowledge off --budget 8 --estimate
for r in 1 2 3 4 5; do for k in off on; do
  python -m recon.evals suite --model claude-sonnet-5-5 --runs $r --knowledge $k --budget 8; done; done
python -m recon.evals suite-report
```
