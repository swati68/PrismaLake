# PrismaLake agent instructions

## Purpose and specifications

PrismaLake is NYU CS-GY 6513 Big Data's Fall 2026 final project. It moves expensive
analytical and semantic workloads off operational PostgreSQL into an Apache
Iceberg lakehouse, processes them with Apache Spark, and returns results as
ordinary PostgreSQL tables. Talent matching demonstrates the reproducible
PostgreSQL → Iceberg → Spark → PostgreSQL loop. Benchmarks and Data Humanism
analysis examine scalability, information loss, uncertainty and ranking visibility.

Before changing the project, read both original specifications completely,
including tables and the PLAN's dataset selection:

- [Proposal](docs/Project%20Proposal.docx): objectives and motivation.
- [Approved PLAN](docs/PLAN.pages), with a [readable export](docs/PLAN.txt): implementation authority for architecture,
  stack, ownership, interfaces and schedule; takes precedence over the proposal.

The Pages PLAN has a complete text export for Linux/non-Pages agents. Verify
`docs/PLAN.pages` against the SHA-256 recorded in `docs/PLAN.txt` before using
the export; if they differ, re-extract the original rather than rely on stale text.
The Word proposal is a DOCX ZIP with its text in `word/document.xml`.
Preserve both originals. Do not redesign or simplify the approved architecture.
Read [README.md](README.md) for executable onboarding commands,
[contracts/ASSUMPTIONS.md](contracts/ASSUMPTIONS.md) for decision ownership/status,
[docs/run-lifecycle.md](docs/run-lifecycle.md) for the ordered run, retry and
publication sequence, [docs/glossary.md](docs/glossary.md) for the one word used
per concept, [docs/decisions/](docs/decisions/) for architecture decision
records, and the relevant module instructions. These summaries do not replace
the PLAN. These links resolve (`tests/unit/test_markdown_links.py`).

## Implemented and pending

Implemented: SQL/JSON contracts, deterministic synthetic fixtures, shared config,
Spark/JDBC/table/UTC/run-logging helpers, pinned local Docker services, tests,
GitHub Actions and read-only Dataproc preflight tooling.

Member 1 also implements ingestion, Djinni preparation/loading, Iceberg scale
generation, the shared runner, thin Airflow DAG, benchmark tooling, and the
standalone Dataproc deployment bundle. The canonical local project uses the
seed-42, 200-candidate/200-job Djinni sample in a dedicated database and isolated
warehouse roots. [Local commands](docs/team-handoff.md#canonical-local-djinni-run)
cover preparation, execution, and inspection.

Implemented by Member 3, tested on fixtures only: the publish stage
(`stages/publish/`) and the run digest (`common/digest.py`), see
[ADR 1](docs/decisions/0001-publication.md); the analyze stage
(`analysis/run.py`), its PostgreSQL analysis tables and the report figures, see
[ADR 4](docs/decisions/0004-proxy-groups.md) and
[ADR 5](docs/decisions/0005-analysis-outputs.md).
Member 2 implements distributed MiniLM features and all three matchers.
Dataproc end-to-end evidence and the full benchmarks are pending. Use recorded
manifests and benchmark fingerprints when reporting performance.

## Architecture and stage interfaces

| Stage | Reads | Writes | Owner |
| --- | --- | --- | --- |
| Ingest | PostgreSQL `app.candidates`, `app.jobs` | Iceberg `lake.candidates`, `lake.jobs`, `lake.ingestion_state` | Member 1 |
| Features | Raw lake candidates/jobs | `lake.candidate_features`, `lake.job_features` | Member 2 |
| Match | Feature tables, agreed table-based metadata access | `lake.matches` | Member 2 |
| Publish | LSH rows from `lake.matches` | PostgreSQL `prismalake.matches`, `prismalake.latest_matches` | Member 3 |
| Analyze | Lake tables and `lake.run_manifest` | Charts and aggregate exports | Member 3 |

Ingestion uses Spark JDBC, an `updated_at` watermark and Iceberg `MERGE INTO`.
Features preserve raw context, extract skills/confidence and embed text across
executors. MLlib LSH reduces candidate pairs; keyword and exact matchers supply
baselines behind one interface. Matches include component scores, final score,
score ranges and ranks. Publication stages data and swaps to final in one
transaction. Applications query the latest successful run with plain SQL.

Stages communicate only through agreed tables. Never import another stage's
implementation, even between features and matching
(`tests/unit/test_stage_boundaries.py`). Put reusable infrastructure
in `common/`. Each stage accepts a `run_id`, is safely rerunnable, runs independently
and appends timing/counts to `lake.run_manifest`. Airflow holds no business logic.
The required stage CLI is:

```sh
spark-submit stages/<stage>/run.py --config conf/<env>.yaml --run-id <id>
```

Owners add `run.py`, `core.py`, a module README and fixture tests when their
implementation phase is authorized. Analysis lives in `analysis/`; its exact
entry-point filename is not specified by the PLAN.

## Stack and environments

- PostgreSQL 16 + pgvector locally; Supabase for the hosted PostgreSQL demo.
- Spark/PySpark/Spark SQL/JDBC/MLlib; Iceberg on **Hadoop HDFS on NYU Dataproc**.
- Initial `all-MiniLM-L6-v2` embeddings: normalized 384-dimensional arrays,
  distributed through `mapInPandas`, model loaded once per executor. A driver
  Python loop does not meet the PLAN. The local image includes the pinned
  ONNX export. Dataproc uses the approved localized model archive.
- Airflow for scheduling, dependencies and backfills. The shared runner
  submits stages directly to Dataproc in YARN client mode. Remote Airflow waits
  for standalone Dataproc success. NYU JupyterHub supports exploration and analysis.
- Docker Compose for local fixtures; pytest and GitHub Actions for checks.

README records exact local pins. The Spark runtime aligns with the verified
Dataproc Spark, Scala, Python, Java major and JDBC versions. The local HadoopCatalog
defaults to `/warehouse/local/source` on the persistent `/warehouse` volume
and uses Spark `local[2]`. The
[Dataproc runbook](docs/dataproc.md) records the manually verified runtime,
Iceberg and JDBC component setup, and the approved PostgreSQL-on-master
deployment path. Member 1 still verifies master database access from workers,
roles, capacity, and standalone stage runs. Members 2 and 3 verify their
distributed model and serving dependencies. Supabase is the optional hosted
demo and its project capacity is still unverified.

Infrastructure comes from `conf/local.yaml`, `dataproc.yaml`, `supabase.yaml` and
10x/100x overlays. Use `common.config.load_config`; inject connections, catalog,
warehouse, table names and dependencies through config, not business code.
Compose injects private `.env` values; Python does not source that file directly.

## Ownership and onboarding

Team: **Swati Singh (Member 1)**, **Sanjana Chaudhary (Member 2)** and **Ashley
Goluoglu (Member 3)**, who also planned and architected the project. Confirm
a user's role from their own statement before acting on it.

| Role | Owned directories and responsibilities | Module instructions |
| --- | --- | --- |
| Member 1 | `common/`, `stages/ingest/`, `orchestration/`, `scripts/`, `infrastructure/`; platform/data prep, ingestion, scale tooling, orchestration, benchmark harness, B1/B2/B3 and B5 with Member 3 | [Ingest](stages/ingest/AGENTS.md), [Airflow](orchestration/airflow/AGENTS.md) |
| Member 2 | `stages/features/`, `stages/match/`; extraction, distributed embeddings, matchers, scoring/uncertainty, B4 | [Features](stages/features/AGENTS.md), [Match](stages/match/AGENTS.md) |
| Member 3 | `stages/publish/`, `analysis/`, report figures/structure; publication, app queries, humanist analysis/charts, B5 with Member 1 | [Publish](stages/publish/AGENTS.md), [Analysis](analysis/AGENTS.md) |

Shared schemas, fixtures, config, root documentation, tests and CI are integration
surfaces. Preserve them regardless of who will implement the producer. Member 1
owns common helper implementation, not unilateral downstream semantic policy.

For “I am Member X; verify infrastructure and prepare my environment”:

1. Read both specifications, the three root onboarding documents and that role's
   linked module instructions. Inspect the checkout and preserve existing work.
2. Follow README prerequisite, private configuration, startup, fixture and test
   commands, including Airflow checks. Reuse a working `.env`; do not rotate it
   or overwrite valuable local outputs just to repeat onboarding.
3. Identify the role's pending decisions in ASSUMPTIONS.md, prepare an owned
   feature branch using README, and report readiness and actual check results.
4. Develop against raw/feature/match fixtures without waiting for other stages.
   Do not implement stages or another member's algorithms during onboarding.

## Contracts and approval boundaries

PLAN Section 5 fixes required fields. `contracts/schemas/*.schema.json` is the
machine-readable source; `scripts/render_contracts.py` generates both SQL files.
Check generation rather than hand-editing derived SQL. Scores are 0–1, timestamps
UTC (Ruff `DTZ` catches naive datetimes in Python code), raw tables retain
source text and soft deletions, and deleted entities never appear in matches. Preserve matcher and uncertainty fields, LSH-only serving,
the required index and `latest_matches` view.

ASSUMPTIONS.md is the decision-status reference:

- **Finalized Member 1:** source/raw types and nullability, ID-based current state,
  category partitions, per-source watermark state, inclusive replay with 300-second
  lookback/60-second lag, serialized writers, and raw commit before state advance.
  Timestamp discipline and bounded late commits are prerequisites, not proven CDC.
- **Shared review:** downstream keys/nullability, per-matcher/tie rules, metadata
  snapshot access, lineage, immutable completed runs and manifest conventions.
- **Member 2:** extraction, matcher parameters, score formula/weights, missingness
  and uncertainty methods within PLAN requirements.
- **Member 3:** publication/recovery and analysis implementation. Decided: the
  `published_runs` ledger and its five fields (no status), published = visible
  through `latest_matches`, immutable retained runs (recompute = new `run_id`),
  same-digest retry no-op, conflicting digest rejected, latest by
  `(published_at, run_id)`. Staging table, lock, digest, empty-run policy and
  deletion audit are decided in
  [ADR 1](docs/decisions/0001-publication.md). Open: post-publication deletion
  visibility, refresh interval, recompute scope and the other open items in
  [run lifecycle](docs/run-lifecycle.md).
- **Remote verification:** PostgreSQL-on-master permissions and reachability,
  HDFS capacity, distributed Python/model, and standalone end-to-end execution.

An implemented validator or passing test does not establish teammate approval.
Before freeze, affected owners confirm unspecified shared interfaces; after
freeze, changes require agreement from everyone affected plus synchronized SQL,
fixtures, tests and consumers. Do not discard required fields to resolve a choice.

## Coding guidelines

Python code in every owned directory follows these rules.

- Small, focused functions; Single Responsibility Principle for every
  function, module and class. Stage business logic stays in pure `core.py`
  functions; I/O goes through `common/`. (Ruff `C901`; allow list in
  `tests/unit/test_complexity_allow_list.py` may only shrink.)
- DRY: extract duplicated logic into shared functions. Reusable
  infrastructure belongs in `common/`, never copied between stages and never
  imported across stages.
- Simplicity over cleverness: readable, straightforward code that teammates
  can debug and hand off.
- Minimize global state: scope variables tightly; pass config and Spark
  sessions explicitly instead of module-level singletons. (Ruff `PLW0603`)
- Handle errors deliberately: guard clauses and input validation at
  boundaries, specific exception types, chain with `raise ... from err`;
  never swallow exceptions or fail silently. (Ruff `BLE`, `S110`, `TRY002`,
  `TRY004`, `TRY201`, `B904`)
- Automated tests for every behavior (unit tests on fixtures, integration
  where infrastructure is involved); TDD is encouraged.
- Security: treat external input as untrusted, validate and parameterize SQL,
  never hard-code credentials, keep pinned dependencies current. (Ruff
  `S608`, `S105`–`S107`)

Naming follows PEP 8: `snake_case` functions and variables, `PascalCase`
classes, `UPPER_SNAKE_CASE` constants. Use nouns for data and classes
(`invoice_total`, `Customer`) and verbs for functions (`fetch_invoice()`,
`validate_email()`). Prefix booleans with `is_`, `has_`, `can_` or `should_`
(`is_authenticated`, `has_permission`) and avoid double negatives. Prefer full
words over abbreviations unless universally understood (`url`, `id`, `sql`,
`jdbc`). Use one term per concept across the codebase: `common.tables` uses
`read_table`/`append_rows`, so do not add a `fetch_table` or `load_table`
synonym for the same operation. (`tests/unit/test_glossary_words.py`)

Ruff is the linter and formatter, configured in `pyproject.toml` and run by
CI. The container mounts the repository read-only, so run the checks there
exactly as CI does: `docker compose exec -T spark pl-python -m ruff check
--no-cache .` and `docker compose exec -T spark pl-python -m ruff format
--check --no-cache .`. Apply formatting and fixes on the host with the version
pinned in `requirements.lock` (`ruff==0.8.6`), for example `pipx run
ruff==0.8.6 format .`; other versions may format differently and fail CI. Fix
findings rather than adding ignores; a necessary `# noqa: <code>` carries a
reason (Ruff `PGH004`, `tests/unit/test_noqa_reasons.py`). Each check is proven
by a failing case in `tests/lint-cases/`; see
[ADR 3](docs/decisions/0003-enforce-written-rules.md).

## Development, security and integration

Use feature branches and PRs with at least one reviewer, as the PLAN specifies.
Passing CI is required. Agent-created branches
use `codex/` unless instructed otherwise. Follow README's branch/PR workflow and
report blockers as GitHub Issues when authorized. Commit/push only when authorized
by the current task. Do not overwrite teammate work or force-push shared branches.

`main` has no branch protection, so the merge rule is a team convention: never
push to `main` directly; every change reaches it through a pull request that
merges only after the CI `foundation` check passes (`gh pr checks <number>
--watch`, then `gh pr merge <number> --merge`). Never merge a failing PR; fix it
on the branch.

Use the pinned container environment and fixture tests. CI runs unit/contracts,
infrastructure and available module tests; it explicitly reports missing stages.
Once all four real entry points exist, it runs them on an isolated clean lake
seeded only with source inputs and validates real outputs. Failing required
checks block merging; no passing stubs or silent skips. Keep Airflow thin.

Generate private credentials with `scripts/init_env.py`; never commit `.env`,
credential-bearing URLs, provider keys or notebook/log secrets. Source stages use
read credentials; serving uses a writer scoped to `prismalake`. Bootstrap credentials
are local fixture/setup tools only. Preserve remote TLS requirements.

Commit only small synthetic/anonymized fixtures and reviewed report artifacts.
Keep raw/scale datasets, models/caches, lake files, volumes and runtime state out
of Git. Record code/config/data/model versions, run IDs, input snapshots and
actual counts/timings; distinguish synthetic scale runs, cached embeddings,
extrapolation and failed runs from measured complete-pipeline results.

Reuse the canonical `prismalake` Compose project. Isolate fixture/regression
databases and warehouse paths, retain useful run evidence, and obtain approval
before removing existing containers, volumes, warehouses or datasets.

The PLAN uses Djinni English recruitment data: about 230K candidates × 142K jobs
(~3×10¹⁰ pairs). Its ~150K job source corpus differs from the 141,897-record English
split; report loaded counts/subsets. Synthetic 10x/100x data goes directly to the
lake. The proposal's 10¹¹-pair example is motivation, not an executed benchmark.

B1 measures pgvector exact top-50 time/memory at 1K/10K/100K/full candidates; B2
per-stage data scaling; B3 10x with 2/4/8 executors; B4 LSH recall@50 versus exact
and runtime; B5 latest-view serving latency. Humanist work covers information loss,
score-range overlap, group visibility and semantic/keyword differences, with an
anonymized portrait per key finding. Proxy groups are defined in
[ADR 4](docs/decisions/0004-proxy-groups.md); they are not demographics. Acknowledge the dataset's single-country, IT-only limits.

## Schedule

Approved window: Nov 17–30, 2026. Contracts/helpers/fixtures/CI target Nov 18;
local/Dataproc tracer bullet Nov 19; parallel build Nov 20–23; real 1x run Nov 24;
code freeze Nov 25 end of day; benchmarks/analysis Nov 26–27; report/slides Nov
28–29; rehearsal/buffer Nov 30. These are targets, not completion evidence.
Mon/Wed/Fri async check-ins and Day 3/8 live syncs support integration. Cut optional
features rather than pipeline stages if integration slips. Report any lighter
replacement for proposed Spark NLP; do not add proposal-only scope or choose an
unspecified chart/extraction tool for another owner.
