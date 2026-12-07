# PrismaLake

PrismaLake is a PostgreSQL → Apache Iceberg → Apache Spark →
PostgreSQL pipeline for NYU CS-GY 6513 Big Data, Fall 2026. It moves expensive
analytical and semantic workloads off an operational database and returns results
as ordinary PostgreSQL tables. Talent matching demonstrates scale, information
loss, uncertainty and whose profiles rankings surface.

**Implemented:** frozen contracts, deterministic fixtures, Djinni preparation and
loading, incremental ingestion, Iceberg scale generation, distributed MiniLM
features, LSH and evaluation matchers, transactional publication, analysis,
the shared runner, Airflow DAG and benchmark harnesses. The local Djinni sample
uses seed 42 with 200 candidates and 200 jobs.

**Pending verification:** the full Dataproc pipeline and PLAN benchmarks.
The local B2 ingestion measurement is partial.

Read [AGENTS.md](AGENTS.md), [contract decisions](contracts/ASSUMPTIONS.md), the
[approved PLAN](docs/PLAN.pages) ([readable export](docs/PLAN.txt)) and
[proposal](docs/Project%20Proposal.docx).
The PLAN governs implementation and Section 5 governs required schema fields.
[Advanced handoff notes](docs/team-handoff.md) describe helper APIs and remote checks.

## Architecture and stack

```text
PostgreSQL app.candidates / app.jobs
  → Spark JDBC, watermark, MERGE INTO → Iceberg raw tables
  → skills/confidence + distributed embeddings → Iceberg feature tables
  → LSH / keyword / exact matching → lake.matches
  → LSH staging + transactional publication → PostgreSQL prismalake.matches
  → prismalake.latest_matches → plain SQL application queries

All stages append lake.run_manifest → benchmarks and Data Humanism analysis.
Airflow invokes stage CLIs; modules communicate through agreed tables.
```

| Layer | Pinned local foundation / approved intent |
| --- | --- |
| Database | PostgreSQL 16.10 + pgvector 0.8.0 |
| Compute | Spark 3.5.3, Scala 2.12.18, Python 3.11.14, Java 11 (Temurin 11.0.33+10) |
| Lake | Iceberg 1.8.1 HadoopCatalog; local filesystem volume, **HDFS on NYU Dataproc** |
| JDBC | PostgreSQL driver 42.7.8 |
| Orchestration | Airflow 2.10.5, LocalExecutor, separate PostgreSQL metadata database |
| Shared tests/config | `requirements.lock`, pytest, JSON Schema, PyYAML, psycopg |
| Planned model/matching | all-MiniLM-L6-v2, normalized 384-dimensional arrays, distributed `mapInPandas`, MLlib LSH and baselines |
| Planned analysis | Spark jobs and NYU JupyterHub notebooks |

Images use multi-platform digests and jars use checksums. Spark dependencies are
isolated from Airflow's base Python environment; `pl-python` selects the Spark/test
runtime. Both environments use the pinned Python 3.11.14 interpreter and keep
their package sets separate. Verify Dataproc executor access to the target
PostgreSQL separately.

## Clone, configure and start

Prerequisites: Git with access to this repository, host Python 3 (3.11 recommended),
Docker Engine/Desktop and Docker Compose v2.24+ (v5 works). Allocate at least
**4 CPUs, 8 GB Docker memory and 15 GB disk**. Linux, macOS and Windows/WSL2 are
intended hosts; images support AMD64 and ARM64. Do not force x86 emulation on
Apple Silicon. The initial build needs Docker Hub, PyPI and Maven Central; local
execution needs no university/Supabase credentials or model download.

```sh
git clone git@github.com:swati68/PrismaLake.git
cd PrismaLake
git --version
python3 --version
docker version
docker compose version
python3 scripts/init_env.py
docker compose -p prismalake config --quiet
docker compose -p prismalake build spark
docker compose -p prismalake up -d --wait --wait-timeout 240
docker compose -p prismalake ps -a
```

The clone command requires a GitHub SSH key authorized for the repository.
`init_env.py` creates a private mode-0600 `.env` with random local credentials and
refuses to overwrite an existing file. On an existing checkout, reuse its working
`.env`; do not rerun initialization. Do not use the blank password template as a
working `.env`, commit credentials, or change passwords without migrating existing
PostgreSQL roles. Compose injects `.env`; Python reads process environment only.

PostgreSQL binds to `127.0.0.1:55432`, Airflow to [localhost:8080](http://localhost:8080).
Change private `.env` ports before startup if occupied. Airflow login values are
in your `.env`. Containers use `postgres:5432`; run local tools inside the image.
Spark uses `local[2]` and defaults to `file:///warehouse/local/source` on the
persistent `/warehouse` volume. The old `file:///warehouse` catalog root remains
available for explicit inspection or migration. For an existing project already
on the current image, restart with the private environment you already use:

```sh
docker compose -p prismalake start --wait --wait-timeout 120
docker compose -p prismalake ps --all
```

When upgrading an older PrismaLake image, use `docker compose -p prismalake build spark`
followed by `docker compose -p prismalake up -d --wait --wait-timeout 240` to apply
the new image while retaining the named volumes.

Run [the real Djinni workflow](docs/team-handoff.md#canonical-local-djinni-run)
in the same project with its dedicated PostgreSQL database and sibling
warehouse paths. Use isolated databases and warehouses for regressions.
Earlier pre-freeze warehouses may need the [reviewed layout migration](docs/team-handoff.md#check-an-existing-iceberg-warehouse).
The [standalone smoke commands](docs/team-handoff.md#run-standalone-ingest-on-a-clean-clone)
exercise the fresh default before onboarding fixtures are loaded.

## Load fixtures and verify everything

Run fixture loading and integration tests in a separate database and warehouse
on the canonical services. The fixture loader replaces lake fixture tables and
upserts known PostgreSQL rows. It rejects remote profiles and leaves the
append-only manifest intact. Keep the scratch locations until cleanup is reviewed.

```sh
fixture_db="prismalake_fixture_$(date -u +%Y%m%d%H%M%S)"
docker compose -p prismalake exec -T postgres bash -s -- --database-only "$fixture_db" \
  < infrastructure/init-postgres.sh
pl_fixture() {
  docker compose -p prismalake exec -T \
    -e PRISMALAKE_LOCAL_POSTGRES_DATABASE="$fixture_db" \
    -e PRISMALAKE_LOCAL_WAREHOUSE="file:///tmp/$fixture_db/warehouse" spark "$@"
}
pl_fixture pl-python -m scripts.load_fixtures --confirm-local-fixtures
pl_fixture pl-python -m scripts.validate_fixtures
pl_fixture pl-python -m scripts.generate_fixtures --check
pl_fixture pl-python -m scripts.render_contracts --check
pl_fixture pl-python -m pytest tests/unit tests/contracts tests/integration stages/ingest/tests -p no:cacheprovider
docker compose -p prismalake exec -T airflow-webserver airflow db check
docker compose -p prismalake exec -T airflow-scheduler airflow jobs check --job-type SchedulerJob --local
pl_fixture pl-python -m scripts.run_module_tests
pl_fixture pl-python -m ruff check --no-cache .
pl_fixture pl-python -m ruff format --check --no-cache .
pl_fixture pl-python -m scripts.pipeline_status
```

The container mounts the repository read-only, so apply formatting on the host
with the pinned version: `pipx run ruff==0.8.6 format .`.

All services should be healthy; `airflow-init` should exit with code 0. Tests
exercise PostgreSQL 16, pgvector, role permissions, JDBC, Spark/distributed Arrow,
Iceberg create/write/read/MERGE/snapshots/rollback, category partitions, fixture
reloading and run logging. Airflow commands check metadata DB connectivity and a
live scheduler. Unit/contracts check configuration, schemas, determinism, UTC,
watermarks, embeddings and ranking invariants.

Fixtures provide 200 candidates, 50 jobs, raw and feature examples, 675 lake
matches across three matchers and 225 LSH serving rows under `run_id='fixture-v1'`.
They include empty/missing fields, 10 deleted candidates and 5 deleted jobs.
One-hot vectors, fixed scores and the example manifest are not model/benchmark
results; the example manifest event is not seeded. Fixture metadata records hashes
and counts. To inspect the serving view:

```sh
docker compose -p prismalake exec -T postgres psql -U postgres -d "$fixture_db" -c "SELECT job_id, candidate_id, final_score, score_low, score_high, rank FROM prismalake.latest_matches ORDER BY job_id, rank LIMIT 10;"
```

Pipeline status reports whether the four serving entry points are available.
The source-only fixture runner exercises serving and both baseline matchers
in an isolated lake. Use [the ingestion module](stages/ingest/README.md) for
standalone ingestion and failure-recovery checks.

## Independent member onboarding

A teammate can tell their coding agent:

> Read AGENTS.md, README.md, and contracts/ASSUMPTIONS.md. I am Member X. Verify my local infrastructure works and prepare my development environment according to my responsibilities.

The agent must then read the original PLAN/proposal and relevant module
instructions, execute the checks above, identify pending decisions, and prepare
an owned branch. Onboarding does not authorize starting business-stage logic.

| Role | Owned paths / responsibilities | Read next |
| --- | --- | --- |
| Member 1 — Swati Singh | `common/`, `stages/ingest/`, `orchestration/`, `scripts/`, `infrastructure/`; platform/ingestion, scale tooling, benchmark harness, B1/B2/B3 and shared B5 | [Ingest](stages/ingest/AGENTS.md), [Airflow](orchestration/airflow/AGENTS.md) |
| Member 2 — Sanjana Chaudhary | `stages/features/`, `stages/match/`; extraction, embeddings, matchers/scoring, B4 | [Features](stages/features/AGENTS.md), [Match](stages/match/AGENTS.md) |
| Member 3 — Ashley Goluoglu | `stages/publish/`, `analysis/`, report figures/structure; publication, humanist work, B5 with Member 1 | [Publish](stages/publish/AGENTS.md), [Analysis](analysis/AGENTS.md) |

Ashley Goluoglu (Member 3) also planned and architected the project. Each person
declares their role to their agent.
Member 2 can start features from seeded raw tables or matching from seeded feature
tables. Member 3 can start publishing/analysis from seeded matches. Neither needs
another member's implementation. Use `common/` helpers, not cross-stage imports.
Model packages and actual MiniLM execution remain Member 2 work.

`contracts/ASSUMPTIONS.md` separates finalized Member 1 defaults from shared
interfaces and Member 2/3 choices. Confirm downstream keys/nullability, ranking/ties,
metadata/snapshot access, publication ledger/retries/latest behavior and manifest
conventions with affected owners before freeze. Existing validators/tests enforce
a development baseline, not proof of teammate agreement.

## Branches, pull requests and CI

Start from a clean checkout; preserve existing work rather than resetting it:

```sh
git status --short
git fetch origin
git switch main
git pull --ff-only origin main
```

Human branches are `<name>/<feature>`; agent-created branches default to
`codex/` (see [AGENTS.md](AGENTS.md)).

Then choose the command for your role (or reuse a suitable existing feature branch):

```sh
# Member 1 (or reuse your existing ingestion branch)
git switch -c codex/member-1-ingest
# Member 2: use this instead of the Member 1 command
git switch -c codex/member-2-features
# Member 3: use this instead of the Member 2 command
git switch -c codex/member-3-serving
```

Before your first commit, verify your own Git author with `git var GIT_AUTHOR_IDENT`;
if unset, configure your own verified name/email or GitHub noreply address locally.
Do not copy another teammate's identity. For authorized work, run relevant tests,
review staged changes for secrets, open a PR, and request at least one reviewer
as the PLAN specifies. Merge after required CI passes. Member 2 example:

```sh
git diff --check
git add stages/features stages/match
git diff --cached --stat
git commit -m "Describe the completed member-owned change"
git push -u origin HEAD
```

Open a pull request targeting `main` on [GitHub](https://github.com/swati68/PrismaLake/pulls).
Member 3 stages `stages/publish` and `analysis` instead. Coordinate shared edits
and post-freeze interface changes; update schemas, generated SQL, fixtures, tests
and consumers together. Report blockers as GitHub Issues. Do not force-push main.

[CI](.github/workflows/ci.yml) runs on pull requests and on pushes to main: locked unit/contracts,
real Docker services, Airflow checks, infrastructure tests and available module
tests. It explicitly reports missing stages. Once all four real entry points
exist, it runs them on an isolated clean lake seeded only with source inputs and
validates the outputs. Required failures fail CI. Check the current result in
[Actions](https://github.com/swati68/PrismaLake/actions). `main` has no branch
protection, so merge only through a pull request whose `foundation` check has
passed (`gh pr checks <number> --watch`); never push to `main` directly.

## Orchestrate the pipeline

One runner submits the existing stage CLIs locally or to Dataproc. Airflow
uses the same submission code and defaults to manual runs. The shared serving
path runs LSH before publish. Submit keyword and exact with
`--stage match --matcher keyword` and `--stage match --matcher exact` under the
same run ID and profile. Submit `--stage analyze` after evaluation to compare
visibility on the shared job cohort.
See [orchestration commands](docs/team-handoff.md#run-the-pipeline).
Use the [isolated Airflow tests](docs/team-handoff.md#test-airflow-with-submission-doubles)
to check scheduling and failure behavior without adding mock runs to the live UI.

## Configuration, stop and restart

- `conf/local.yaml`: local source reader, scoped serving writer and bootstrap role.
  `PRISMALAKE_LOCAL_POSTGRES_DATABASE` selects a separate database on the same
  local PostgreSQL service when passed into the Spark process.
- `conf/dataproc.yaml`: approved HDFS and PostgreSQL settings for source and
  serving. `conf/dataproc-ingest.yaml` uses the same settings for source-only runs.
- `conf/supabase.yaml`: hosted PostgreSQL with local compute. Dataproc plus Supabase
  uses `dataproc.yaml` with the same remote database values.
- `conf/scale_1x.yaml`, `conf/scale_10x.yaml` and `conf/scale_100x.yaml`:
  standalone Dataproc profiles for a 1x copy and synthetic scale inputs.
  Each reads from the baseline warehouse and writes to its own HDFS root.
  Use `conf/local_scale_1x.yaml`, `conf/local_scale_10x.yaml` or
  `conf/local_scale_100x.yaml` for local smoke runs.

Follow the [standalone Dataproc runbook](docs/dataproc.md) for remote
checks, the PostgreSQL-on-master deployment, scale generation and distributed
Python. The baseline and all three scale roots must be disjoint. Downstream
stages take the same scale profile as their `--config`.

```sh
docker compose -p prismalake stop
docker compose -p prismalake start --wait --wait-timeout 120
```

Keep one long-lived project, `prismalake`. Archive evidence from temporary
projects before reviewing cleanup. Init SQL runs on a new PostgreSQL volume.
Existing warehouses and databases require explicit migration if their layout
differs.

The PLAN's Nov 17–30, 2026 schedule and ownership remain authoritative. Keep secrets,
raw/scale datasets, models/caches, lake files, local volumes and runtime outputs
out of Git. Report actual measurements separately from plans, synthetic examples
and extrapolations; acknowledge the dataset's single-country/IT-only limits.
