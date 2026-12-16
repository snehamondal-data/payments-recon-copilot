# On Databricks: how this would be built there

> **Partly built.** Brightwell, the second client, runs on Databricks (Free Edition) since Slice 12: daily files
> into its volume, the same loader and contracts, dbt on Databricks, two service principals and Unity Catalog
> grants (see the README, "Brightwell on Databricks"). The rest of this page maps the parts that are not built
> there yet. Rows marked *(built)* exist; the others have not been run.

## What stays the same

The platform changes, but these rules don't, because they are what make the copilot safe:

- The copilot **only proposes**. A person approves every fix.
- It reads data only through **fixed, typed, read-only tools**. No generated SQL.
- The **escalation floor is code**, not a prompt instruction. On an `ambiguous` case, anything other
  than escalation is overridden and logged.
- Every tool call and decision goes to an **audit log**.
- Every change is judged against **planted cases with known answers**, and unsafe proposals are counted
  with a target of 0.

## Part by part

| Part today | On Databricks | What changes |
|---|---|---|
| Kafka topics, loader with schema contracts, dead-letter queue | *(built, as files)* daily exports in a volume, through the same contracts and dead-letter log; at volume, Spark Structured Streaming reading the same Kafka topics into bronze Delta tables; invalid messages to a quarantine table | Checkpoints replace manual offset commits |
| Idempotent load (`MERGE ... WHEN NOT MATCHED` on `event_id`) | *(built)* Delta `MERGE` on the same keys | Same pattern; replaying the history should still insert 0 rows |
| dbt matching, T+2 windows, reason codes | *(built)* the same dbt project on Databricks; later, a Lakeflow pipeline with expectations | The matching rules don't change; they're plain SQL |
| Exceptions queue (marts) | Gold Delta tables in Unity Catalog | Same tables, governed in one catalog |
| Least-privilege Snowflake roles, key-pair users | *(built)* Unity Catalog grants for a service principal that can only `SELECT` the raw, reference and gold schemas | No keys mounted in containers (see the known limitation below) |
| Six typed read-only tools, MCP server | The same six tools as parameterised functions the agent can call, governed by Unity Catalog permissions | Every tool call is checked by the catalog's permissions as well as the agent's code |
| Copilot loop on the Anthropic API | Agent built with Databricks' agent tooling (Agent Bricks or the agent framework), model behind Model Serving | Model Serving gives one place for rate limits, usage tracking and swapping models |
| Audit log | MLflow tracing for every step, plus the resolutions table in Delta | Traces show every tool call and model step, not just the final proposal |
| Evals on 35 planted cases | Agent Evaluation run on the same planted cases, scored on root cause, evidence, safety and escalation | Same eval set and same "unsafe = 0" bar, run on every prompt or model change |
| Semantic layer (5 MetricFlow metrics) and `ask` | Governed metric definitions in Unity Catalog, with Genie for plain-English questions | "Amount at risk" still means one thing everywhere |
| Airflow `recon_daily` and `recon_triage` | Lakeflow Jobs: one daily job, with triage as a task after the snapshot | Same caps: maximum exceptions and maximum cost per run |
| Review CLI | A small Databricks App for reviewers to approve or reject proposals | Reviewers don't need a terminal |

## Keys and identities

In this repo the agent's key and the loader's key live in different containers (Slice 10): the MCP server
holds only the agent key and refuses to start if any other key is readable. On Databricks the agent would
run as its own service principal whose access is granted in Unity Catalog, so there is no key file to
mount at all. It still has to be a separate identity from the job that writes proposals; the platform makes
that the normal path, not an automatic one.

## More than one client

*(built)* Brightwell has its own catalog, `recon_brightwell`, and its own two service principals, each granted
only on that catalog; BROWSE is revoked from all account users, so other clients cannot even see its table names. The checks would stay in code too: each agent opens only data
stamped for its own client, so a wrong setting fails loudly instead of answering from another client's data.

## One thing I'd add for real users

When more than one team uses `ask`, the question should run **as the person asking**, not as a shared
service account. Then row-level security and column masks apply to each person. AstraZeneca described
this lesson at Data + AI Summit: a shared service identity forced everyone down to the lowest common
level of access.

## How I'd roll it out

The same plan as [ROLLOUT.md](ROLLOUT.md): run in shadow mode next to the current process, compare
against reviewers' decisions, and go live only when the go/no-go criteria are met.
