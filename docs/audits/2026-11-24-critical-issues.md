# Foundation audit: critical issues (2026-11-24)

> **Action required for everyone**
>
> **(a) Pull `main` after the merge.** The `ashley/dev` contract changes are being merged to `main`: `lake.run_manifest` gains a nullable `matcher` column (required for `stage = 'match'`, null otherwise); `lake.matches` is partitioned by `(run_id, matcher)`; and `log_run(..., matcher=)` validates its manifest row before the stage body runs, so an invalid stage/matcher pair fails immediately. Rebase or merge `main` into your branch.
>
> **(b) Rebuild your local lake once after pulling.** Lake tables are `CREATE TABLE IF NOT EXISTS` and are never altered, so an older warehouse keeps the old `lake.matches` and `lake.run_manifest`, and writes then fail. The Compose project is `prismalake` and the volume is `warehouse`, so the Docker volume is `prismalake_warehouse`. This deletes all local lake data, so back up anything valuable first. The PostgreSQL contracts did not change; keep `postgres-data`.
>
> ```sh
> docker compose down
> docker volume ls --filter name=prismalake_warehouse
> docker volume rm prismalake_warehouse
> docker compose up -d --wait --wait-timeout 240
> docker compose exec -T spark pl-python -m scripts.load_fixtures --confirm-local-fixtures
> docker compose exec -T spark pl-python -m pytest tests/integration -p no:cacheprovider
> ```
>
> **(c) Contracts are frozen as of this merge** (`contracts/ASSUMPTIONS.md`, "Contract freeze"). From now on, any schema change needs the agreement of every affected owner, as the PLAN requires, and lands together with its generated SQL, fixtures, tests and consumers. Behaviour rules still under review, such as rank ties (C8), are decided by their owners.

Findings come from two independent reviews (contracts/CI/hygiene and code quality) of `ashley/dev` at `6aa30e9`. Each finding was then checked against the code at `ashley/dev` commit `c221b7d`; file:line references point to that commit. Each item has a GitHub issue with a ready-to-paste prompt for your coding agent.

## Summary

| ID | Title | Severity | Owner | Issue |
| --- | --- | --- | --- | --- |
| C1 | Shared JDBC reads run as one partition with a hard-coded fetchsize | critical | @swati68 | [#1](https://github.com/swati68/PrismaLake/issues/1) |
| C2 | Add a shared helper for rerunnable writes keyed by run_id | critical | to be confirmed | [#2](https://github.com/swati68/PrismaLake/issues/2) |
| C3 | validate_row re-reads the schema and rebuilds the validator for every row | critical | @swati68 | [#3](https://github.com/swati68/PrismaLake/issues/3) |
| C4 | CI end-to-end pipeline check uses bare assert statements | critical | @swati68 | [#4](https://github.com/swati68/PrismaLake/issues/4) |
| C5 | Scale overlays cannot reach the stage CLI and would write into the 1x lake | critical | @swati68 | [#5](https://github.com/swati68/PrismaLake/issues/5) |
| C6 | Prove rerun safety, incremental ingest and concurrent matcher writes | critical | @swati68, @sanjana7668-eng | [#6](https://github.com/swati68/PrismaLake/issues/6) |
| C7 | run_manifest records configured executors, not the executors that ran | critical | @swati68 | [#7](https://github.com/swati68/PrismaLake/issues/7) |
| C8 | Rank validation exists twice with different tie rules; decide the rule and keep one validator | critical | @sanjana7668-eng, @swati68 | [#8](https://github.com/swati68/PrismaLake/issues/8) |
| C9 | Bring common/ and scripts/ in line with the Coding guidelines (staged) | critical | @swati68 | [#9](https://github.com/swati68/PrismaLake/issues/9) |
| C10 | Merge to main only through a pull request whose CI passes | critical | @agoluoglu | [#10](https://github.com/swati68/PrismaLake/issues/10) |
| M1 | Move the publication digest to common/ and make it distributed and order-independent | high (being fixed by Member 3) | @agoluoglu | [#11](https://github.com/swati68/PrismaLake/issues/11) |
| M2 | Run orchestration (Airflow DAG) tests in CI | medium (being fixed by Member 3) | @agoluoglu | [#12](https://github.com/swati68/PrismaLake/issues/12) |
| L1–L14 | Lower-priority issues, see the index at the end | low | various | one issue each |

## Critical issues

### C1. Shared JDBC reads run as one partition with a hard-coded fetchsize

Issue: [#1](https://github.com/swati68/PrismaLake/issues/1)

**Owner:** @swati68 · **Severity:** critical

**Problem**
`common.tables.read_table` reads `app.*` and `prismalake.*` tables through Spark JDBC with only `dbtable` set. It accepts no partitioning options (`partitionColumn`/`lowerBound`/`upperBound`/`numPartitions` or `predicates`), and `fetchsize` is fixed at `"1000"` in code instead of config. Every source read is one Spark task over one PostgreSQL connection.

**Files affected**
- `common/jdbc.py:25-38` (`jdbc_options`; fixed `fetchsize` at line 34)
- `common/tables.py:25-35` (JDBC branch at lines 34-35, no way to pass read options)
- `conf/base.yaml`, `conf/local.yaml`, `conf/dataproc.yaml`, `conf/supabase.yaml` (no JDBC read settings)

**Why it matters**
A full or backfill ingest of ~230K candidates (long resume text) and ~142K jobs runs as a single task on one executor, whatever the cluster size. B2 (per-stage scaling) and B3 (2/4/8 executors) cannot show any ingest speed-up. To fix it later, ingest would have to bypass `common/`, which breaks the "I/O goes through `common/`" rule in AGENTS.md. Incremental reads still benefit from Spark's filter pushdown on `updated_at`, so the main impact is on full loads and on benchmark validity.

**Assumptions**
- Spark JDBC without partition options reads into exactly one partition (Spark 3.5 default).
- Source volumes are the PLAN's Djinni counts; 10x/100x scale data goes straight to the lake, so this affects 1x ingest and B1/B2 source reads.
- The source database can accept a small number of parallel read connections. Supabase capacity is unverified, so the partition count must be configurable and default to today's behaviour.
- Source IDs are strings, so `partitionColumn` must be a numeric/date/timestamp column (for example `updated_at`) or the read must use `predicates`.

**Recommended fix**
1. Add a per-role `jdbc` read section to config (for example `fetchsize`, `num_partitions`, and either a `partition_column` with bounds or a predicate strategy). Defaults keep the current single-partition behaviour locally.
2. `jdbc_options(config, role)` reads `fetchsize` from config.
3. `read_table` accepts optional, validated JDBC read options (or `predicates`) from the caller; it rejects any option that would override `url`, `user`, `password` or `driver`.
4. Document the options in `docs/team-handoff.md` so ingest (Member 1) and B1 tooling can use them without bypassing `common/`.

**Prompt for your coding agent**
```text
Read AGENTS.md (root, including "Coding guidelines"), stages/ingest/AGENTS.md,
contracts/ASSUMPTIONS.md and docs/team-handoff.md before changing anything.

Task: make shared JDBC reads in common/ scalable and config-driven.
- common/jdbc.py: jdbc_options(config, role) takes fetchsize from config
  (new per-role JDBC read settings in conf/*.yaml); default stays 1000.
- common/tables.py: read_table(...) accepts optional JDBC read options
  (partitionColumn/lowerBound/upperBound/numPartitions, or predicates).
  Reject options that override url, user, password or driver with a specific
  exception type. Keep the current single-partition default.
- Keep the change inside common/, conf/ and tests/. Do not implement ingestion.

Write the tests first:
- unit: fetchsize comes from config; credential keys cannot be overridden;
  invalid partition settings are rejected.
- integration: read app.candidates with 4 partitions; assert 200 rows and
  frame.rdd.getNumPartitions() == 4; the default read is unchanged.

Run on the host: pipx run ruff==0.8.6 format .
Then in the container:
  docker compose exec -T spark pl-python -m ruff check --no-cache .
  docker compose exec -T spark pl-python -m ruff format --check --no-cache .
  docker compose exec -T spark pl-python -m pytest tests/unit tests/contracts -p no:cacheprovider
  docker compose exec -T spark pl-python -m pytest tests/integration -p no:cacheprovider

Acceptance criteria: all checks pass; no hard-coded fetchsize remains in
common/; a caller can request N JDBC partitions through read_table; local
defaults behave exactly as before; the new config keys are documented.
```

### C2. Add a shared helper for rerunnable writes keyed by run_id

Issue: [#2](https://github.com/swati68/PrismaLake/issues/2)

**Owner:** Assignee: to be confirmed · **Severity:** critical

**Problem**
The only stage write helper in `common/` is `append_rows`, a plain Iceberg append. If features or match is retried under the same `run_id` (an Airflow retry or a manual rerun), the shared helper writes a second copy of that run's rows. The feature tables are not partitioned, so there is no cheap way to replace one run's rows.

**Files affected**
- `common/tables.py:38-41` (`append_rows`); `common/tables.py:44-52` (`replace_fixture_table`, local fixture seeding only)
- `contracts/schemas/lake_candidate_features.schema.json`, `contracts/schemas/lake_job_features.schema.json` (`"x-partition-by": []`)
- `contracts/iceberg.sql:5-15, 39-49` (feature tables unpartitioned); `contracts/iceberg.sql:66-81` (`lake.matches` already `PARTITIONED BY (run_id, matcher)`)
- `contracts/ASSUMPTIONS.md:170` (safe retries under the same logical run ID, shared review); `docs/run-lifecycle.md:407` ("rerun that task only; it replaces its own slice")

**Why it matters**
AGENTS.md requires every stage to be safely rerunnable. Duplicate rows break the match key `(run_id, job_id, candidate_id, matcher)`, double the B2 row counts, and change the publication digest, so a legitimate retry of publish would be rejected as "conflicting content". A MERGE on the full key for every retry would rewrite data files across ~7M LSH rows per run (top-50 for ~142K jobs) plus the baselines; a partition-aligned overwrite only swaps file references in metadata.

**Assumptions**
- Retries reuse the same `run_id` (ASSUMPTIONS.md:170; run-lifecycle.md failure table).
- One stage attempt writes one run slice (one matcher slice for match).
- Iceberg 1.8.1 `DataFrameWriterV2.overwrite(condition)` deletes whole data files that match the filter and fails when a file only partly matches. The filter must therefore line up with the partition spec. Confirm this in the integration test.
- Raw tables (`lake.candidates`, `lake.jobs`) are out of scope: ingest uses MERGE by source ID. `lake.run_manifest` stays append-only.

**Recommended fix**
1. Add `common.tables.overwrite_run_slice(frame, config, logical, run_id, **slice_values)`. It accepts only `lake.*` tables, checks that `run_id` and every key in `slice_values` (for example `matcher="lsh"`) is a partition column in the table's schema, and checks that the frame holds only rows for that slice. It then calls `frame.writeTo(name).overwrite(col("run_id") == lit(run_id) & ...)`.
2. Partition `lake.candidate_features` and `lake.job_features` by `run_id` so the replace stays metadata-only. This is a contract change after freeze: Member 2 must agree, and the schemas, generated SQL, fixtures and tests change together. Everyone then rebuilds their local lake.
3. Agree how this relates to `x-write-mode: "merge"` on these tables (for example a new mode name, or a note that the helper is the slice-level merge).
4. Stages keep owning their algorithms. The helper is generic I/O only.

**Prompt for your coding agent**
```text
Read AGENTS.md (root, including "Coding guidelines"), stages/features/AGENTS.md,
stages/match/AGENTS.md, contracts/ASSUMPTIONS.md (shared-review table and the
manifest section) and docs/run-lifecycle.md sections 4-5 and the failure table.

Task: add a shared, idempotent run-slice writer to common/tables.py.
- overwrite_run_slice(frame, config, logical, run_id, **slice_values)
  - only lake.* tables; reject append-only tables (x-write-mode)
  - run_id and every slice key must be partition columns from the table's
    schema (x-partition-by); otherwise raise a specific exception
  - reject a frame that contains rows outside the slice
  - write with frame.writeTo(table).overwrite(<run_id [and matcher] condition>)
- Only if Member 2 has agreed in the issue thread: set x-partition-by to
  ["run_id"] for lake_candidate_features and lake_job_features, then run
  python -m scripts.render_contracts and python -m scripts.generate_fixtures,
  and commit the regenerated SQL and fixtures together.
- Do not touch stage code. Do not import across stages.

Write the tests first (integration, local Iceberg):
- writing the same slice twice leaves exactly one copy (row count unchanged);
- writing lsh does not change keyword/exact rows of the same run_id;
- writing run B does not change run A;
- a non-partition slice key, a non-lake table, an append-only table and a
  frame with foreign rows are each rejected.

Run on the host: pipx run ruff==0.8.6 format .
Then in the container:
  docker compose exec -T spark pl-python -m ruff check --no-cache .
  docker compose exec -T spark pl-python -m ruff format --check --no-cache .
  docker compose exec -T spark pl-python -m pytest tests/unit tests/contracts -p no:cacheprovider
  docker compose exec -T spark pl-python -m pytest tests/integration -p no:cacheprovider

Acceptance criteria: all checks pass; rerunning a slice is idempotent and
does not touch other slices; the helper is documented in docs/team-handoff.md;
any contract change has the affected owners' agreement recorded in the issue.
```

### C3. validate_row re-reads the schema and rebuilds the validator for every row

Issue: [#3](https://github.com/swati68/PrismaLake/issues/3)

**Owner:** @swati68 · **Severity:** critical

**Problem**
`validate_row` calls `schema(table)`, which reads and parses the JSON file from disk, and builds a new `Draft202012Validator` on every call. `validate_rows` calls it once per row, so N rows cost N+1 file reads and N validator builds. These validators already run on collected real stage output, not only on fixtures.

**Files affected**
- `common/contracts.py:18-22` (`schema` reads the file each time), `:32-34` (`validate_row`), `:52-57` (`validate_rows` loop), `:90-92` (`spark_rows` calls `validate_rows`)
- `scripts/run_fixture_pipeline.py:78-82` and `:97` (collect real output, then `validate_rows`)
- `common/run_logging.py:49` and `:60` (`log_run` validates its row up front, then `spark_rows` validates it again; cheap for one row)
- `docs/team-handoff.md:28` (the "fixture-sized only" limit is documented here, not in the module)

**Why it matters**
The CI end-to-end check validates every collected row of every stage table. With the fixture that is a few hundred rows; if anyone points it, or `spark_rows`, at a real run (~7M match rows per matcher), the per-row disk read and validator build dominate and the driver must also hold all rows. It also invites stage owners to reuse a helper that cannot scale.

**Assumptions**
- Schemas do not change while a process runs, so caching per process is safe.
- Row-list validation is meant for fixtures and CI only; production validation is distributed and owned by stage owners (docs/team-handoff.md:28-29).

**Recommended fix**
1. Cache `schema()` (for example `functools.lru_cache`, returning a copy or a read-only mapping) and build the validator once per table.
2. In `validate_rows`, build the validator once and reuse it for all rows.
3. State the fixture-sized limit in the `common/contracts.py` module docstring and in `validate_rows`'s docstring.
4. Leave `log_run`'s single-row validation as it is.

**Prompt for your coding agent**
```text
Read AGENTS.md (root, including "Coding guidelines"), contracts/ASSUMPTIONS.md
and docs/team-handoff.md before changing anything.

Task: make common/contracts.py validation cost O(1) schema loads per table.
- Cache schema(table) per process without letting callers mutate the cached
  dict (return a deep copy or an immutable view).
- Build one Draft202012Validator per table and reuse it in validate_row and
  validate_rows.
- Add the "fixture-sized only; not for production validation" limit to the
  module docstring and validate_rows docstring.
- Keep the public function names and behaviour unchanged (renames are tracked
  separately). Do not change stage code.

Write the tests first:
- validate_rows on 1,000 rows reads each schema file at most once (patch
  Path.read_text or count calls to the loader);
- a caller mutating the returned schema does not affect later validation;
- all existing contract tests still pass unchanged.

Run on the host: pipx run ruff==0.8.6 format .
Then in the container:
  docker compose exec -T spark pl-python -m ruff check --no-cache .
  docker compose exec -T spark pl-python -m ruff format --check --no-cache .
  docker compose exec -T spark pl-python -m pytest tests/unit tests/contracts -p no:cacheprovider
  docker compose exec -T spark pl-python -m pytest tests/integration -p no:cacheprovider

Acceptance criteria: all checks pass; one schema read and one validator build
per table per process; behaviour and error messages unchanged.
```

### C4. CI end-to-end pipeline check uses bare assert statements

Issue: [#4](https://github.com/swati68/PrismaLake/issues/4)

**Owner:** @swati68 · **Severity:** critical

**Problem**
The CI end-to-end check in `scripts/run_fixture_pipeline.py` uses bare `assert` for four of its gates: all stages succeeded in the manifest, no deleted entity in matches, and served rows equal LSH rows in both directions. Python removes `assert` statements under `-O` or `PYTHONOPTIMIZE`, so these gates would silently pass.

**Files affected**
- `scripts/run_fixture_pipeline.py:88` (manifest stages succeeded)
- `scripts/run_fixture_pipeline.py:94` (deleted entities never matched)
- `scripts/run_fixture_pipeline.py:98-99` (latest_matches equals the LSH slice)
- `scripts/run_fixture_pipeline.py:81` raises `AssertionError` explicitly; it survives `-O` but uses a type meant for `assert`.

**Why it matters**
This is the only check that proves the real ingest → features → match → publish loop works, and CI relies on it once all four stages exist. A gate that can disappear without anyone noticing violates the "no passing stubs or silent skips" rule in AGENTS.md, and the deleted-entity rule is a PLAN requirement.

**Assumptions**
- Nobody runs this script with `-O` today, but environments such as Airflow workers or a Dataproc wrapper can set `PYTHONOPTIMIZE`.
- The check must fail loudly with a message that says which gate failed.

**Recommended fix**
Add a small specific exception (for example `PipelineVerificationError`) and a helper such as `require(condition, message)` that raises it. Replace every bare `assert` and the explicit `AssertionError` with it. Each message names the gate and the table.

**Prompt for your coding agent**
```text
Read AGENTS.md (root, including "Coding guidelines" on error handling) and
docs/run-lifecycle.md before changing anything.

Task: remove every bare assert from scripts/run_fixture_pipeline.py.
- Define a specific exception (e.g. PipelineVerificationError) and raise it
  with a message naming the failed gate and table.
- Replace lines 81, 88, 94, 98 and 99 (current numbering) with it.
- Do not change what is checked. Keep the change inside scripts/ and tests/.

Write the tests first (unit, no Spark needed): extract each verification into
a small function that takes plain inputs (e.g. the set of succeeded stages,
the deleted-match count, the two difference counts), then test that each
raises PipelineVerificationError on bad input, including when run with
python -O (run one test through subprocess with -O to prove it).

Run on the host: pipx run ruff==0.8.6 format .
Then in the container:
  docker compose exec -T spark pl-python -m ruff check --no-cache .
  docker compose exec -T spark pl-python -m ruff format --check --no-cache .
  docker compose exec -T spark pl-python -m pytest tests/unit tests/contracts -p no:cacheprovider
  docker compose exec -T spark pl-python -m pytest tests/integration -p no:cacheprovider

Acceptance criteria: grep finds no bare assert in scripts/ outside tests;
every gate fails under python -O; all checks pass.
```

### C5. Scale overlays cannot reach the stage CLI and would write into the 1x lake

Issue: [#5](https://github.com/swati68/PrismaLake/issues/5)

**Owner:** @swati68 · **Severity:** critical

**Problem**
`conf/scale_10x.yaml` and `conf/scale_100x.yaml` contain only a `scale` block: no `extends`, no `version`, no catalog or table settings. The stage CLI takes a single `--config`, so the overlays cannot be used there; loading one alone fails with `KeyError: 'postgres'` at `common/config.py:78`, before the version check at line 81. Even when combined through `load_config(..., overlays=[...])`, they keep the 1x warehouse and table names, so 10x/100x rows would land in the 1x tables.

**Files affected**
- `conf/scale_10x.yaml:1-3`, `conf/scale_100x.yaml:1-3`
- `common/config.py:73-82` (single path plus programmatic `overlays`; no CLI path for overlays)
- `conf/base.yaml:2-18` (catalog and table names shared by every scale)
- `README.md:209-211` (documents only the Python `overlays=` call)
- Note: `catalog.namespace` only drives `CREATE NAMESPACE` (`common/tables.py:15-17`); physical table names carry their own `lake.` prefix, so changing the namespace alone does not isolate tables.

**Why it matters**
B2 (per-stage data scaling) and B3 (10x with 2/4/8 executors) need clean, separate 10x/100x lakes. Mixed rows would corrupt both benchmarks and the 1x results that analysis and publication read, and the PLAN's required stage CLI cannot select a scale at all.

**Assumptions**
- B2/B3 run on Dataproc through the PLAN CLI `spark-submit stages/<stage>/run.py --config conf/<env>.yaml --run-id <id>`.
- Synthetic 10x/100x data goes directly to the lake (AGENTS.md), so scale runs need their own warehouse or table names.
- A separate HDFS warehouse per scale is acceptable for storage and permissions (to confirm in Member 1's Dataproc preflight).

**Recommended fix**
Make each overlay a complete, CLI-usable config: `extends: dataproc.yaml` plus its own warehouse (for example `${DATAPROC_ICEBERG_WAREHOUSE_10X}`), and keep the `scale` block. A separate warehouse isolates every lake table without renaming them. Add a local variant only if Member 1 wants local scale smoke tests. Update the README and `.env.example`.

**Prompt for your coding agent**
```text
Read AGENTS.md (root, including "Coding guidelines"), stages/ingest/AGENTS.md,
orchestration/airflow/AGENTS.md, README.md "Configuration" and
contracts/ASSUMPTIONS.md before changing anything.

Task: make conf/scale_10x.yaml and conf/scale_100x.yaml usable as the single
--config of the stage CLI and isolate their lake from the 1x lake.
- Each overlay: extends dataproc.yaml, keeps its scale block, and sets its own
  catalog.warehouse from a new required environment variable
  (e.g. DATAPROC_ICEBERG_WAREHOUSE_10X / _100X). Add the variables to
  .env.example with blank values.
- Make load_config fail with a clear, specific error (not KeyError) when a
  file has no version or no postgres section.
- Update README "Configuration" to show the CLI form.
- Keep the change inside conf/, common/config.py, README.md, .env.example and
  tests/. Do not implement a scale generator.

Write the tests first (unit):
- load_config("conf/scale_10x.yaml", environ=...) works on its own and yields
  scale.factor 10 and an hdfs:// warehouse different from the 1x warehouse;
- the same for 100x;
- a config file without version/postgres raises the new specific error.

Run on the host: pipx run ruff==0.8.6 format .
Then in the container:
  docker compose exec -T spark pl-python -m ruff check --no-cache .
  docker compose exec -T spark pl-python -m ruff format --check --no-cache .
  docker compose exec -T spark pl-python -m pytest tests/unit tests/contracts -p no:cacheprovider
  docker compose exec -T spark pl-python -m pytest tests/integration -p no:cacheprovider

Acceptance criteria: both overlays load through the single --config path;
their warehouses differ from 1x; missing sections give a clear error; all
checks pass.
```

### C6. Prove rerun safety, incremental ingest and concurrent matcher writes

Issue: [#6](https://github.com/swati68/PrismaLake/issues/6)

**Owner:** @swati68 (fixtures, runner, Iceberg concurrency) and @sanjana7668-eng (matcher task selection) · **Severity:** critical

**Problem**
Nothing tests that the pipeline is safe to rerun or that ingest picks up only changes.
- There is one source batch only: every source row has the same `updated_at`, and no second batch has updates or new soft deletes.
- The CI pipeline runner runs each stage once, never reruns, and calls match once with no matcher selection. The design proposes three matcher tasks.
- No test exercises two concurrent commits to the local Iceberg warehouse.

**Files affected**
- `data/fixtures/app_candidates.jsonl`, `data/fixtures/app_jobs.jsonl` (single batch; `scripts/generate_fixtures.py:13,45,60` sets one `STAMP` for all rows)
- `scripts/run_fixture_pipeline.py:57-68` (one pass, one `match` call, no rerun or idempotency check)
- `docs/run-lifecycle.md:84, 171-203` (three matcher tasks, one slice per task; matcher selection open for Member 2 at :201-203, :421)
- `docs/run-lifecycle.md:199, 425` (HadoopCatalog concurrency open for Member 1)
- `docker-compose.yml:12` (`AIRFLOW__CORE__PARALLELISM: "2"`), `conf/local.yaml:4` (`file:///warehouse`)

**Why it matters**
The PLAN's Member 1 "done when" criterion is that reruns pick up only changes. AGENTS.md requires every stage to be safely rerunnable. Without a second batch, the 300-second lookback, the 60-second lag, update-in-place and late soft deletes are unproven, and a deleted entity could survive into matches. Parallel matcher tasks commit to the same table at the same time; if the local catalog loses a commit, B4 runtime and recall comparisons are made on missing data.

**Assumptions**
- Match runs as three tasks (`match_lsh`, `match_keyword`, `match_exact`), as proposed in run-lifecycle.md. This still needs Member 2's confirmation.
- Retries reuse the same `run_id`. C2 supplies the shared slice writer.
- Local Airflow runs up to two tasks at once (parallelism 2), so concurrent local commits will happen.

**Recommended fix**
1. (@swati68) Add a small second source batch fixture: updated rows, newly soft-deleted rows, and a row whose `updated_at` equals the watermark (boundary case). Keep it synthetic and deterministic.
2. (@sanjana7668-eng) Decide how a match task selects its matcher (extra CLI flag or per-matcher config overlay; run-lifecycle.md:201-203) and record it.
3. (@swati68) Extend `run_fixture_pipeline.py`: run all stages, run them again under the same `run_id` and assert identical outputs with no duplicates; then load batch 2, run a new `run_id`, and assert that updates and new deletes are applied and deleted entities are absent from matches. Run the three matcher tasks as separate commands.
4. (@swati68) Add an integration test that makes two concurrent appends (threads or processes) to `lake.run_manifest` and to two different `lake.matches` slices, and asserts both commits are present. If it fails, serialize matcher tasks locally and record that.

**Prompt for your coding agent**
```text
Read AGENTS.md (root, including "Coding guidelines"), stages/ingest/AGENTS.md,
stages/match/AGENTS.md, orchestration/airflow/AGENTS.md,
contracts/ASSUMPTIONS.md (Member 1 ingestion defaults) and
docs/run-lifecycle.md sections 4-5 before changing anything.

Task (Member 1 part; the matcher selection must already be decided by
Member 2 and written in docs/run-lifecycle.md):
1. Add a deterministic second source batch to scripts/generate_fixtures.py
   (updates, new soft deletes, one updated_at equal to the watermark),
   regenerate fixtures, and update scripts/validate_fixtures.py.
2. Extend scripts/run_fixture_pipeline.py: run the stages twice with the same
   run_id and assert outputs are identical and duplicate-free; then load
   batch 2, run a new run_id and assert updates/deletes are applied and no
   deleted entity appears in lake.matches. Invoke the three matcher tasks
   separately using the agreed selection method.
3. Add tests/integration/test_concurrent_commits.py: two concurrent appends
   to lake.run_manifest and to two different lake.matches slices; assert all
   rows are present afterwards.
Keep the change inside scripts/, data/fixtures/ and tests/. Do not implement
stage logic and do not import stage code.

Write the tests first. Then:
Run on the host: pipx run ruff==0.8.6 format .
Then in the container:
  docker compose exec -T spark pl-python -m ruff check --no-cache .
  docker compose exec -T spark pl-python -m ruff format --check --no-cache .
  docker compose exec -T spark pl-python -m pytest tests/unit tests/contracts -p no:cacheprovider
  docker compose exec -T spark pl-python -m pytest tests/integration -p no:cacheprovider

Acceptance criteria: fixtures have a validated second batch; the runner
proves rerun idempotency and incremental behaviour once the real stages
exist; the concurrency test passes or matcher tasks are serialized locally
with the reason recorded in docs/run-lifecycle.md; all checks pass.
```

### C7. run_manifest records configured executors, not the executors that ran

Issue: [#7](https://github.com/swati68/PrismaLake/issues/7)

**Owner:** @swati68 · **Severity:** critical

**Problem**
`log_run` writes `num_executors` from `config["spark"]["num_executors"]`. That value is never applied to Spark: no code sets `spark.executor.instances` or disables dynamic allocation, and `conf/dataproc.yaml` has `spark.conf: {}`. The manifest records what the config says, not what ran.

**Files affected**
- `common/run_logging.py:45` (`"num_executors": int(config["spark"]["num_executors"])`)
- `conf/dataproc.yaml:5-9` (`num_executors: ${DATAPROC_NUM_EXECUTORS}`, `conf: {}`)
- `common/spark.py:8-36` (does not use `num_executors`)
- `contracts/ASSUMPTIONS.md:171, 289-290` (executor-count convention still to be agreed)

**Why it matters**
B3 measures 10x with 2, 4 and 8 executors. If the manifest says 4 while Spark ran with a different count, the scaling chart and any speed-up claim are wrong, and nothing in the data shows it. This is a measurement-honesty problem for the report.

**Assumptions**
- Dataproc enables Spark dynamic allocation by default, so the live executor count changes during a job unless it is disabled. Member 1 should confirm this in the Dataproc preflight.
- B3 runs use `spark-submit` on Dataproc with `conf/dataproc.yaml` (or a scale overlay, see C5).

**Recommended fix**
1. For benchmark runs, apply the executor count: set `spark.executor.instances` from `num_executors` and `spark.dynamicAllocation.enabled=false` through config (or pass them to `spark-submit`).
2. Record the observed count: read the executor list from the Spark status tracker at the end of the attempt, excluding the driver, and write that to the manifest. If observed and configured differ, log a warning or fail benchmark runs.
3. Agree the definition (peak, final, or fixed) with Members 2 and 3, and record it in ASSUMPTIONS.md, because B3/B4 analysis consumes it.

**Prompt for your coding agent**
```text
Read AGENTS.md (root, including "Coding guidelines"), stages/ingest/AGENTS.md,
contracts/ASSUMPTIONS.md (manifest convention section) and
docs/run-lifecycle.md before changing anything.

Task: make lake.run_manifest.num_executors an observed value.
- Add a small function in common/ (e.g. count_active_executors(spark)) that
  returns the number of executors excluding the driver, read from the Spark
  status tracker (JVM SparkContext statusTracker().getExecutorInfos() or an
  equivalent). In local mode it returns 1 (the local process), matching the
  current documented convention.
- log_run records that observed value at the end of the attempt.
- Let conf/dataproc.yaml (and scale overlays) set spark.executor.instances
  from num_executors and spark.dynamicAllocation.enabled=false for benchmark
  runs.
- Keep the change inside common/, conf/ and tests/. Do not change the schema.

Write the tests first:
- unit: log_run writes the value returned by an injected/mocked executor
  counter, not the config value;
- integration (local[2]): the recorded num_executors is 1.

Run on the host: pipx run ruff==0.8.6 format .
Then in the container:
  docker compose exec -T spark pl-python -m ruff check --no-cache .
  docker compose exec -T spark pl-python -m ruff format --check --no-cache .
  docker compose exec -T spark pl-python -m pytest tests/unit tests/contracts -p no:cacheprovider
  docker compose exec -T spark pl-python -m pytest tests/integration -p no:cacheprovider

Acceptance criteria: the manifest stores the observed executor count; the
Dataproc config pins the executor count for benchmarks; the definition is
recorded in contracts/ASSUMPTIONS.md; all checks pass.
```

### C8. Rank validation exists twice with different tie rules; decide the rule and keep one validator

Issue: [#8](https://github.com/swati68/PrismaLake/issues/8)

**Owner:** @sanjana7668-eng (decides the ranking and tie rule) and @swati68 (one shared validator) · **Severity:** critical

**Problem**
Two validators check `rank` in `lake.matches`, and they enforce different rules. The shared one in `common/` requires a candidate-ID tie-break; the fixture script only requires scores not to increase. The tie-break is hard-coded in `common/`, although ranking and ties are a shared-review item that Member 2 proposes.

Who does what:
- **Member 2's match stage produces `rank`.** Member 2 decides the ranking and tie rule.
- **Member 1's shared code validates it** (`common/contracts.py`, `scripts/validate_fixtures.py`).
- **Member 3's publish and analysis consume it.** `latest_matches` is read in rank order, and the B4 recall@50 and visibility analysis depend on which candidate wins a tie at rank 50.

| Check | `common/contracts.py:63-72` (`validate_rows`) | `scripts/validate_fixtures.py:42-49` |
| --- | --- | --- |
| Group | `(run_id, job_id, matcher)` | `(job_id, matcher, run_id)` (same groups) |
| Ranks contiguous from 1 | Yes | Yes |
| Order within a group | `final_score` descending, then `candidate_id` ascending for equal scores | `final_score` non-increasing; any order among equal scores |
| Equal scores, candidate IDs in descending order | Rejected | Accepted |

`validate_fixtures` also calls `validate_rows` (`scripts/validate_fixtures.py:25`), so today the stricter rule wins and the second copy adds nothing. If either copy changes on its own, the two will silently disagree.

**Files affected**
- `common/contracts.py:63-72`
- `scripts/validate_fixtures.py:37-49`
- `contracts/ASSUMPTIONS.md:165` (ranking row: "Member 2 proposes ranking behavior; Member 3 confirms consumer interpretation")
- `stages/match/AGENTS.md:37-40` (candidate-ID tie ordering is provisional)

**Why it matters**
At 50 results per job, ties at the cut-off decide who is visible. A non-deterministic tie rule makes reruns produce different top-50 sets, so the same-digest retry check in publish fails, and B4 recall@50 changes between identical runs. Two validators with different rules can let a stage pass one check and fail the other.

**Assumptions**
- Scores are doubles, so exact ties are rare for semantic scores but common for keyword scores, and they occur at the rank-50 cut-off.
- The tie rule is a behaviour rule, not a schema change, so the contract freeze does not settle it (ASSUMPTIONS.md:22-27).

**Recommended fix**
1. @sanjana7668-eng states the rule in the issue: keep "descending `final_score`, then ascending `candidate_id`" or propose another deterministic rule. @agoluoglu confirms it for publish and analysis.
2. @swati68 keeps a single `validate_match_ranking(rows)` in `common/contracts.py` that implements the agreed rule, calls it from `validate_rows`, and deletes the copy in `scripts/validate_fixtures.py:42-49`.
3. Record the decision in ASSUMPTIONS.md and `stages/match/AGENTS.md`.

**Prompt for your coding agent**
```text
Read AGENTS.md (root, including "Coding guidelines"), stages/match/AGENTS.md,
stages/publish/AGENTS.md, analysis/AGENTS.md and contracts/ASSUMPTIONS.md
before changing anything. Do this only after the issue records the ranking
and tie rule agreed by Member 2 and confirmed by Member 3.

Task: one shared ranking validator implementing the agreed rule.
- Add validate_match_ranking(rows) to common/contracts.py: groups by
  (run_id, job_id, matcher); ranks contiguous from 1; order follows the
  agreed rule. Raise a specific exception with the group key in the message.
- validate_rows calls it for match tables; delete the duplicate loop in
  scripts/validate_fixtures.py (lines 42-49).
- Record the rule in contracts/ASSUMPTIONS.md and stages/match/AGENTS.md.
- Keep the change inside common/, scripts/, tests/ and those two docs.

Write the tests first (contracts):
- equal scores in the agreed tie order pass; the reverse order fails;
- a gap in ranks fails; ranks starting at 0 fail;
- groups of different matchers are validated independently.

Run on the host: pipx run ruff==0.8.6 format .
Then in the container:
  docker compose exec -T spark pl-python -m ruff check --no-cache .
  docker compose exec -T spark pl-python -m ruff format --check --no-cache .
  docker compose exec -T spark pl-python -m pytest tests/unit tests/contracts -p no:cacheprovider
  docker compose exec -T spark pl-python -m pytest tests/integration -p no:cacheprovider

Acceptance criteria: exactly one ranking validator exists; it matches the
documented, agreed rule; fixtures still validate; all checks pass.
```

### C9. Bring common/ and scripts/ in line with the Coding guidelines (staged)

Issue: [#9](https://github.com/swati68/PrismaLake/issues/9)

**Owner:** @swati68 · **Severity:** critical (shared API that every stage builds on)

**Problem**
The shared foundation does not yet follow the Coding guidelines in AGENTS.md, and every stage will build on it this week.
- **Long functions with several jobs:** `load_config` reads, merges, expands and runs about 15 validations; `run_fixture_pipeline.main` parses arguments, seeds, checks the lake, launches stages and runs five kinds of verification; `render` builds both SQL dialects; `seed_postgres` nests five levels deep and builds an upsert it then replaces.
- **Generic errors:** every failure is a plain `ValueError` (45 `raise ValueError` sites, 34 of them in `common/`). Missing config sections surface as a bare `KeyError`, and a non-numeric port as Python's own `ValueError` from `int()`, without a message that names the key. Callers such as Airflow retries or publish recovery cannot tell bad config from bad data.
- **Noun-named functions:** `schema`, `utc`, `identifier`, `redacted`, `table_name` and `spark_rows` are nouns, not verbs. `current_snapshot_id` can return `None` but its name does not say so.
- **Unit-test gaps:** no unit tests for `common/jdbc.py`, the guards in `common/tables.py` (snapshot read on a non-Iceberg table, append to a non-lake table, fixture replace outside local), or the `load_config` branches (bad sslmode, port, executor count, embedding dimensions; `merge`; `redacted` on lists).

**Files affected**
- `common/config.py:73-114` (`load_config`, 42 lines); `:66`, `:117`, `:123` (`identifier`, `table_name`, `redacted`)
- `common/contracts.py:18`, `:25`, `:90` (`schema`, `utc`, `spark_rows`)
- `common/tables.py:55-59` (`current_snapshot_id`)
- `scripts/run_fixture_pipeline.py:25-102` (`main`, 78 lines; table lists duplicated at :43-50 and :71-77; `_safe_run_id` called four times; f-string filters at :78, :85, :90)
- `scripts/render_contracts.py:18-102` (`render`, 85 lines; see also L9)
- `scripts/load_fixtures.py:17-68` (`seed_postgres`, 52 lines, with/for/with/if/for; re-implements the UTC conversion from `common/contracts.py:93-99` at :60-66)
- `tests/unit/` (missing tests listed above)

**Why it matters**
Teammates and their agents copy the patterns they find in `common/`. Specific exception types let the orchestrator and publish recovery react correctly, for example retrying a commit conflict but not a contract violation. Missing unit tests on the shared API mean a regression shows up only in a stage owner's integration run, late in the schedule.

**Assumptions**
- Renaming functions changes the shared API that Members 2 and 3 are about to use. Renames need agreement before stages call them, and old names should remain as thin aliases until all callers move.
- Code freeze is Nov 25; risky refactors of working code should not block stage work.

**Recommended fix (staged)**
1. **Now, no API change:** add a small exception hierarchy in `common/` (for example `ConfigError`, `ContractViolation`, `UnsafeIdentifierError`), each subclassing `ValueError` so existing callers and tests keep working; chain with `from err`; add the missing unit tests.
2. **Now, internal only:** split `load_config` into focused validators, split `run_fixture_pipeline.main` into `assert_clean_lake`, `run_stages` and `verify_outputs`, flatten `seed_postgres`, and reuse `spark_rows` for the UTC conversion.
3. **After agreement in this issue:** add verb names (`get_schema`, `parse_utc`, `validate_identifier`, `redact`, `resolve_table_name`, `to_spark_rows`, `find_current_snapshot_id`), keep the old names as aliases, update `docs/team-handoff.md`, then remove the aliases once no caller uses them.

**Prompt for your coding agent**
```text
Read AGENTS.md (root, "Coding guidelines" in full), stages/ingest/AGENTS.md,
docs/team-handoff.md and contracts/ASSUMPTIONS.md before changing anything.

Task, stage 1 and 2 only (no public renames yet):
- Add common/errors.py with ConfigError, ContractViolation and
  UnsafeIdentifierError, each subclassing ValueError. Use them in
  common/config.py, common/contracts.py and common/tables.py; chain every
  re-raise with "from err"; turn missing-section KeyError and int() failures
  in load_config into ConfigError with the key path.
- Split load_config into small validators (catalog, tables, postgres roles,
  runtime limits); split scripts/run_fixture_pipeline.main into
  assert_clean_lake, run_stages and verify_outputs; flatten
  scripts/load_fixtures.seed_postgres; reuse common.contracts for UTC
  conversion instead of the copy in seed_postgres.
- Do not rename public functions in this change. Do not change behaviour.

Write the tests first (unit): jdbc_options/connect option building
(sslrootcert present/absent); tables guards (snapshot on non-Iceberg,
append to non-lake, fixture replace outside local, append-only replace);
load_config errors for bad sslmode, port, executors, embedding dimensions,
missing section; merge; redacted on lists. Each asserts the specific
exception type.

Run on the host: pipx run ruff==0.8.6 format .
Then in the container:
  docker compose exec -T spark pl-python -m ruff check --no-cache .
  docker compose exec -T spark pl-python -m ruff format --check --no-cache .
  docker compose exec -T spark pl-python -m pytest tests/unit tests/contracts -p no:cacheprovider
  docker compose exec -T spark pl-python -m pytest tests/integration -p no:cacheprovider

Acceptance criteria: no function in common/ or the touched scripts exceeds
about 30 lines or 3 nesting levels; every raise in common/ uses a specific
type and chains its cause; the new unit tests pass; existing tests pass
unchanged; the public API is unchanged.
```

### C10. Merge to main only through a pull request whose CI passes

Issue: [#10](https://github.com/swati68/PrismaLake/issues/10)

**Owner:** @agoluoglu · **Severity:** critical

**Problem**
`main` has no branch protection, and none will be set up for this repository, so GitHub does not stop a direct push to `main` or the merge of a pull request whose CI failed. Before this audit, CI had run once (Nov 18, a push to `main`) and the repository had no pull requests, so nothing on `main` beyond the foundation commit has been checked by CI.

**Files affected**
- `.github/workflows/ci.yml` (triggers: `pull_request`, push to `main`, manual; the gate is the `foundation` job)
- `AGENTS.md` "Development, security and integration" (branch/PR workflow)
- `README.md` CI section (says protection "should require this workflow and a reviewer")

**Why it matters**
Teammates branch from `main`. A broken or unchecked change on `main` breaks everyone's work at once, and the contract freeze is only meaningful if `main` holds checked, agreed contracts. CI already runs on every pull request, so the only thing missing is the team rule to wait for it.

**Assumptions**
- Branch protection is not available for this private repository on the plan the team uses, and the team will not change plans.
- The CI `foundation` job is the required gate: lint, unit/contract tests, services, fixtures, integration tests and module tests.
- Review requirements follow the PLAN's team rules; this issue only covers CI.

**Recommended fix**
Adopt and document the rule, enforced by convention:
1. Never push to `main` directly.
2. Every change reaches `main` through a pull request.
3. Merge only after the `foundation` check passes on that pull request (`gh pr checks <number> --watch`, then `gh pr merge <number> --merge`).
4. If CI fails, fix it on the branch; never merge red.
Document the rule in `AGENTS.md` and replace the README sentence about protection with it.

**Prompt for your coding agent**
```text
Read AGENTS.md ("Development, security and integration"). Before merging anything
into main: push your branch, open a pull request to main, run
`gh pr checks <number> --watch` and merge with `gh pr merge <number> --merge` only
when every check passes. Never push to main directly and never merge a failing PR;
fix failures on the branch and wait for CI again.
```

## Being fixed by Member 3

These are Member 3's items. They are listed so everyone knows they are in progress; no action is needed from Members 1 and 2 beyond review.

### M1. Move the publication digest to common/ and make it distributed and order-independent

Issue: [#11](https://github.com/swati68/PrismaLake/issues/11)

**Owner:** @agoluoglu (Member 3 open item "scalable digest"), with review from @swati68 because the code lands in `common/` · **Severity:** high, being fixed by Member 3

**Problem**
The only implementation of `content_sha256` is `payload_digest` in `scripts/generate_fixtures.py`. It sorts all rows in Python and hashes one JSON string, so the whole payload must be collected on the driver. It lives in Member 1's `scripts/`, which the publish stage must not import, and the committed fixtures already pin its exact output, so it silently defines the digest semantics.

**Files affected**
- `scripts/generate_fixtures.py:23-30` (`payload_digest`), `:129` (fixture `content_sha256`)
- `scripts/validate_fixtures.py:11, 53-57` (imports it and checks the fixture ledger)
- `data/fixtures/prismalake_published_runs.jsonl`, `data/fixtures/manifest.json`
- `contracts/ASSUMPTIONS.md:237-238`; `docs/run-lifecycle.md:360, 372, 385-388` (open item)

**Why it matters**
Publish uses the digest to tell a harmless retry (same digest, no-op) from conflicting content (rejected). An LSH run publishes about 7M rows (top-50 × ~142K jobs). Collecting them to the driver to sort and serialize would exhaust driver memory, and a digest that depends on row order would turn a valid retry into a rejection.

**Assumptions**
- About 142K jobs × 50 rows per published run at 1x, more at 10x/100x.
- The digest must not depend on Spark partitioning or row order.
- Spark's own JSON and double formatting differ from Python's `json.dumps`, so the canonical row encoding must be defined once and computed with the same code everywhere.

**Recommended fix**
1. Add a digest module in `common/` with one canonical row encoding (sorted keys, compact separators, UTC ISO timestamps, a fixed float format).
2. On executors (for example `mapInPandas`), compute a SHA-256 for each row, group by `job_id`, sort each job's row digests by `(rank, candidate_id)` and hash them into one job digest.
3. Collect only the ~142K job digests (about 64 bytes each), sort them by `job_id` and hash them on the driver.
4. Use the same function for fixtures: regenerate the fixtures, and have `scripts/validate_fixtures.py` import it from `common/`.
5. Document the algorithm in `docs/run-lifecycle.md` and close the open item.

**Prompt for your coding agent**
```text
Read AGENTS.md (root, including "Coding guidelines"), stages/publish/AGENTS.md,
contracts/ASSUMPTIONS.md (Member 3 section) and docs/run-lifecycle.md
(publication sections and open items) before changing anything.

Task: implement the scalable publication digest in common/.
- New module common/digest.py (name to confirm with Member 1):
  - encode_row_canonically(row) -> bytes: sorted keys, compact separators,
    UTC ISO-8601 timestamps, a fixed float formatting rule.
  - compute_payload_digest(frame) -> str: per-row SHA-256 on executors
    (mapInPandas), per-job digest from row digests sorted by
    (rank, candidate_id), collect only job digests, sort by job_id, hash.
  - compute_payload_digest_from_rows(rows) -> str: same result for Python
    rows (fixtures and tests), sharing the same encoding function.
- scripts/generate_fixtures.py and scripts/validate_fixtures.py use the common
  function; delete payload_digest; regenerate fixtures with
  python -m scripts.generate_fixtures.
- Document the algorithm in docs/run-lifecycle.md; mark the open item done.
- Do not implement the publisher in this change.

Write the tests first:
- unit: shuffled row order gives the same digest; changing one score changes
  it; timestamps with different offsets for the same instant are rejected or
  normalized as documented.
- integration (local Spark): the Spark digest of the fixture LSH rows, with 1
  and 4 partitions, equals the Python digest of the same rows.

Run on the host: pipx run ruff==0.8.6 format .
Then in the container:
  docker compose exec -T spark pl-python -m ruff check --no-cache .
  docker compose exec -T spark pl-python -m ruff format --check --no-cache .
  docker compose exec -T spark pl-python -m pytest tests/unit tests/contracts -p no:cacheprovider
  docker compose exec -T spark pl-python -m pytest tests/integration -p no:cacheprovider
  docker compose exec -T spark pl-python -m scripts.generate_fixtures --check

Acceptance criteria: no digest code remains in scripts/; Spark and Python
digests agree; only per-job digests reach the driver; fixtures regenerated;
all checks pass.
```

### M2. Run orchestration (Airflow DAG) tests in CI

Issue: [#12](https://github.com/swati68/PrismaLake/issues/12)

**Owner:** @agoluoglu · **Severity:** medium, being fixed by Member 3

**Status:** partly fixed on `ashley/dev`. Commit `17d63f5` (merged in `c4e7ddf`) added `scripts/run_module_tests.py`, which CI now calls and which discovers `stages/*/tests` and `analysis/tests`. `orchestration/` tests are still excluded on purpose because they need Airflow's environment, not the Spark runtime.

**Problem**
CI never collects tests under `orchestration/`, so a DAG that fails to import, or a DAG that gains business logic, will not fail CI.

**Files affected**
- `.github/workflows/ci.yml:40-42` (module-test step)
- `scripts/run_module_tests.py:11-12` (`MODULE_TEST_PATTERNS = ("stages/*/tests", "analysis/tests")`)
- `tests/unit/test_run_module_tests.py`

**Why it matters**
Airflow drives the real 1x run (Nov 24 target) and the B2/B3 benchmark runs. A broken DAG import surfaces only when someone opens the Airflow UI or a scheduled run fails.

**Assumptions**
- DAG tests run inside the `airflow-scheduler` or `airflow-webserver` container, which CI already starts (`ci.yml:30-35`).
- Member 1 owns `orchestration/`; this change only adds CI discovery and does not write DAGs.

**Recommended fix**
Add a CI step that runs `pytest` on `orchestration/**/tests` inside the Airflow container when such tests exist, and otherwise prints "none implemented yet". Include a DagBag import check (`DagBag(include_examples=False).import_errors == {}`) once the first DAG lands.

**Prompt for your coding agent**
```text
Read AGENTS.md (root), orchestration/airflow/AGENTS.md and
.github/workflows/ci.yml before changing anything.

Task: make CI collect orchestration tests in the Airflow container.
- Extend scripts/run_module_tests.py (or add a sibling entry point) so it can
  be told which pattern set to run, e.g. --suite spark (stages, analysis) and
  --suite airflow (orchestration/**/tests).
- Add a CI step after "Check Airflow metadata and scheduler":
  docker compose exec -T airflow-scheduler python -m scripts.run_module_tests --suite airflow
  It prints "none implemented yet" and exits 0 when no tests exist.
- Do not write DAGs or DAG tests here (Member 1 owns them).
- Check that pytest is importable in the Airflow image first; if it is not,
  stop and ask before adding any dependency.

Write the tests first (unit): discovery finds orchestration/airflow/tests
with a test file, ignores empty directories, and keeps the spark suite
unchanged.

Run on the host: pipx run ruff==0.8.6 format .
Then in the container:
  docker compose exec -T spark pl-python -m ruff check --no-cache .
  docker compose exec -T spark pl-python -m ruff format --check --no-cache .
  docker compose exec -T spark pl-python -m pytest tests/unit tests/contracts -p no:cacheprovider
  docker compose exec -T airflow-scheduler python -m scripts.run_module_tests --suite airflow

Acceptance criteria: a failing test under orchestration/airflow/tests fails
CI; the step passes when none exist; stage and analysis discovery unchanged.
```

## Lower-priority issues

Each has its own GitHub issue with the full sections and an agent prompt.

| ID | Title | Owner | Issue |
| --- | --- | --- | --- |
| L1 | Add a failing-case test for the deleted-entities-never-match rule | @swati68 | [#13](https://github.com/swati68/PrismaLake/issues/13) |
| L2 | Serving indexes and latest_matches view are hard-coded in the renderer | @swati68, @agoluoglu | [#14](https://github.com/swati68/PrismaLake/issues/14) |
| L3 | requirements.lock pins versions but not hashes | @swati68 | [#15](https://github.com/swati68/PrismaLake/issues/15) |
| L4 | Add a LICENSE or drop "open-source" from the README | @swati68 | [#16](https://github.com/swati68/PrismaLake/issues/16) |
| L5 | Fix small documentation drift (stale dates, DAG shape, branch examples, Ruff) | @agoluoglu, @swati68 | [#17](https://github.com/swati68/PrismaLake/issues/17) |
| L6 | create_spark mutates process environment and lets user conf override catalog keys | @swati68 | [#18](https://github.com/swati68/PrismaLake/issues/18) |
| L7 | json_row labels collected timestamps as UTC without converting them | @swati68 | [#19](https://github.com/swati68/PrismaLake/issues/19) |
| L8 | init_env.py can write a .env with blank passwords | @swati68 | [#20](https://github.com/swati68/PrismaLake/issues/20) |
| L9 | Split render_contracts.render and escape pattern like enum | @swati68 | [#21](https://github.com/swati68/PrismaLake/issues/21) |
| L10 | fetch_jars.py runs at import time and relies on the Dockerfile for its target directory | @swati68 | [#22](https://github.com/swati68/PrismaLake/issues/22) |
| L11 | replay_window duplicates the UTC check and misreports a negative lookback | @swati68 | [#23](https://github.com/swati68/PrismaLake/issues/23) |
| L12 | Reuse common.config.ROOT where scripts already depend on common/ | @swati68 | [#24](https://github.com/swati68/PrismaLake/issues/24) |
| L13 | Tests assert implementation details instead of behaviour | @swati68 | [#25](https://github.com/swati68/PrismaLake/issues/25) |
| L14 | Detect outdated lake tables and document how to rebuild or migrate them | @swati68 | [#26](https://github.com/swati68/PrismaLake/issues/26) |
