# Run lifecycle

This document describes, in order, how one pipeline run moves from PostgreSQL
source tables through the Iceberg lake and Spark stages back to PostgreSQL
serving tables, and how each stage behaves on failure and retry. It is written
for all three members and their agents. It summarizes and does not replace the
approved [PLAN](PLAN.pages) ([readable export](PLAN.txt)), the
[root instructions](../AGENTS.md) or the decision status in
[ASSUMPTIONS](../contracts/ASSUMPTIONS.md). Ingest, features, matching,
publication, analysis and the thin DAG have implementation entry points.
Independent fixture checks and integrated runs provide separate evidence.

## 1. Purpose and status legend

Every statement of behavior carries one of these tags:

| Tag | Meaning |
| --- | --- |
| *[PLAN]* | Fixed by the approved PLAN; owner discretion cannot remove it |
| *[Decided (Member N)]* | Finalized by Member N in ASSUMPTIONS.md or in this document |
| *[Proposed — confirm with X]* | A current proposal or development default; not binding until X agrees |
| *[Open (X)]* | No proposal adopted; X decides, coordinating with the named members |

Member 1 is Swati Singh (platform, ingestion, orchestration), Member 2 is
Sanjana Chaudhary (features, matching) and Member 3 is Ashley Goluoglu
(publication, analysis). A proposal tagged here does not establish another
member's approval; see ASSUMPTIONS for the approval rules before and after
freeze.

## 2. Vocabulary

- **Run.** One logical pass of the pipeline over one set of inputs, identified
  by one `run_id`. Each stage is keyed by `run_id` and is safe to rerun.
  *[PLAN]* The format and generator of `run_id` values are *[Open (Member 1)]*.
- **`run_id`.** The identifier passed to every stage as `--run-id` and
  written into `lake.candidates`, `lake.jobs`, the feature tables,
  `lake.matches`, `lake.run_manifest`, `prismalake.matches` and
  `prismalake.published_runs`. *[PLAN]* for the lake and serving fields; the
  ledger column is *[Decided (Member 3)]*.
- **Attempt.** One execution of one stage for one `run_id`. A retry is a new
  attempt under the same `run_id`. The current manifest convention identifies an
  attempt by `(run_id, stage, started_at)`. *[Proposed — confirm with all stage
  owners]*
- **Iceberg snapshot.** The immutable table state produced by each Iceberg
  commit, identified by a BIGINT snapshot ID. Reading at a snapshot ID
  (`common.tables.read_table(..., snapshot_id=...)`) gives a stable input even
  while other writers commit. *[PLAN]* for Iceberg; helper exists in `common/`.
- **`input_snapshot_id`.** The one primary input snapshot recorded in a
  manifest event and in `prismalake.published_runs`. Current proposal: raw
  candidates for features, `candidate_features` for match, `lake.matches` for
  publish, null for ingestion, whose input is PostgreSQL. *[Proposed — confirm
  with all stage owners]* The full table-to-snapshot map belongs in the saved
  run configuration under `inputs.snapshots`. *[Proposed — confirm with all
  stage owners]*
- **Manifest event.** One row appended to `lake.run_manifest` with timing, row
  counts, executor count and status. Every stage appends one. *[PLAN]* The
  current helper `common.run_logging.log_run` appends one terminal
  `SUCCEEDED` or `FAILED` event when a valid measurement and the lake are
  available. It emits a driver diagnostic if the append cannot be confirmed.
  A hard process death can leave no event, so absence never means success.
  *[Proposed — confirm with all stage owners]*
- **Succeeded.** A stage attempt that completed its writes and appended a
  `SUCCEEDED` manifest event. Pipeline success lives in `lake.run_manifest`.
- **Published.** A run made visible to the application through
  `prismalake.latest_matches` by the Write–Audit–Publish pattern: write the
  rows somewhere the application never reads, audit them, then expose them
  atomically. Publication lives in `prismalake.published_runs`; a row there
  means the run's LSH matches are committed in `prismalake.matches`.
  *[Decided (Member 3)]* A run can succeed in the lake without being published:
  its audit failed, publish has not run, or it is a baseline or benchmark-only
  run. The PLAN's "latest successful run" for `latest_matches` is read as the
  latest published run. *[Decided (Member 3)]*

## 3. End-to-end order

1. The Airflow DAG or plain Dataproc runner uses a logical `run_id` r and a config file
   `conf/<env>.yaml`. *[PLAN]*
2. **Ingest** reads changed rows of `app.candidates` and `app.jobs` over JDBC,
   merges them into `lake.candidates` and `lake.jobs`, advances
   `lake.ingestion_state`, and appends its manifest event. *[PLAN]*
3. **Features** reads the raw lake tables at a pinned snapshot, writes
   `lake.candidate_features` and `lake.job_features` for r, and appends its
   event. *[PLAN]* for tables; pinning *[Proposed — confirm with Members 1
   and 2]*
4. **Match** runs as three tasks, `match_lsh`, `match_keyword` and
   `match_exact`, after features. Each reads the feature tables at a pinned
   snapshot, writes only its own `(r, matcher)` slice of `lake.matches`, and
   appends its own event. *[Proposed by Member 3 — confirm with Member 2 (match)
   and Member 1 (orchestration)]*
5. **Publish** starts once `match_lsh` succeeds. It reads the LSH rows of r at a
   pinned snapshot of `lake.matches`, audits them, stages them in PostgreSQL and
   exposes them in one transaction (Section 6). *[PLAN]* for staging and the
   single-transaction swap; the sequence is *[Decided (Member 3)]* except the
   items listed open in Section 6.
6. **Analyze** starts once publish, `match_keyword` and `match_exact` have
   finished. It reads lake tables and `lake.run_manifest` and writes charts and
   aggregate exports. *[PLAN]* for inputs and outputs; its place in the per-run
   DAG is *[Proposed — confirm with Member 1]*.
7. The application reads `prismalake.latest_matches` with plain SQL. *[PLAN]*

```mermaid
sequenceDiagram
    participant Orch as Airflow or run script
    participant App as PostgreSQL app schema
    participant Lake as Iceberg lake
    participant Spark as Spark stage
    participant Serve as PostgreSQL prismalake schema
    participant Manifest as lake.run_manifest
    Orch->>Spark: spark-submit ingest with run_id r
    Spark->>Lake: read ingestion_state watermark
    Spark->>App: JDBC read of the replay window
    Spark->>Lake: MERGE INTO lake.candidates and lake.jobs
    Spark->>Lake: advance ingestion_state
    Spark->>Manifest: append ingest event
    Orch->>Spark: spark-submit features with run_id r
    Spark->>Lake: read raw tables at a pinned snapshot
    Spark->>Lake: write candidate_features and job_features
    Spark->>Manifest: append features event
    par match_lsh
        Orch->>Spark: spark-submit match for lsh
        Spark->>Lake: write the r and lsh slice of lake.matches
        Spark->>Manifest: append match event
    and match_keyword
        Orch->>Spark: spark-submit match for keyword
        Spark->>Lake: write the r and keyword slice
        Spark->>Manifest: append match event
    and match_exact
        Orch->>Spark: spark-submit match for exact on a sample
        Spark->>Lake: write the r and exact slice
        Spark->>Manifest: append match event
    end
    Orch->>Spark: spark-submit publish with run_id r
    Spark->>Lake: read LSH rows of r at pinned snapshot
    Spark->>Serve: JDBC bulk write to staging
    Spark->>Serve: one transaction inserts matches and published_runs row
    Spark->>Manifest: append publish event
    Orch->>Spark: run analyze with run_id r
    Spark->>Lake: read lake tables and run_manifest
    Spark->>Manifest: append analyze event
```

`lake.run_manifest` is itself an Iceberg table; it is drawn separately because
every stage appends to it.

## 4. Orchestration DAG

```mermaid
flowchart LR
    ingest --> features
    features --> match_lsh
    features --> match_keyword
    features --> match_exact
    match_lsh --> publish
    publish --> analyze
    match_keyword --> analyze
    match_exact --> analyze
```

Each of the four stages under `stages/` runs as one command, a separate Spark
application, with the same `run_id` in every task of a run. *[PLAN]*

```sh
spark-submit stages/<stage>/run.py --config conf/<env>.yaml --run-id <id>
```

Analysis lives in `analysis/`. Its entry point is `analysis/run.py`, with the
same `--config` and `--run-id` arguments as every stage. *[Decided (Member 3)]*
in [ADR 2](decisions/0002-analysis-scope.md). Airflow only calls entry points and holds no
business logic. *[PLAN]* The DAG defaults to manual scheduling
with catchup disabled and one automatic ingestion retry. A new CLI run ID
accepts 1–128 ASCII letters, digits, hyphens or underscores. See the
[orchestration commands](team-handoff.md#run-the-pipeline).

**Matcher submission.** Airflow and the default shared runner submit LSH
for serving. Submit keyword and exact separately for evaluation and run
analysis after the selected matcher attempts finish. Rationale:

- Failure isolation and retry granularity at scale: a failed keyword or exact
  baseline does not force recomputation of LSH matches for ~230K candidates ×
  ~142K jobs.
- Per-matcher executor sizing, so B3 executor scaling and B4 LSH-versus-exact
  runtime are measured per matcher rather than as one mixed application.
- Publish depends only on `match_lsh`, so serving is not blocked by slower
  baselines.
- Exact matching runs on a sample: the full ~3×10¹⁰ pairs are infeasible, and
  exact is the evaluation baseline, not a production cross join. *[PLAN]* for
  exact as a baseline; avoiding a full production all-pairs cross join comes
  from the [match module instructions](../stages/match/AGENTS.md); the sample
  definition is *[Open (Member 2)]*.

Rule: each matcher task writes only its own `(run_id, matcher)` slice of
`lake.matches` and appends its own manifest event. Iceberg commits are
optimistic: concurrent commits to disjoint slices retry against the new table
metadata rather than overwrite each other. *[Proposed — confirm with Members 1
and 2]* `lake.matches` is partitioned by `(run_id, matcher)`, so each task's
slice is its own partition. *[Decided (Member 3)]* Iceberg scopes MERGE and
overwrite conflict validation by the write's conflict-detection filter, not by
the partition spec: the partitioning lets validation be scoped to one slice
only when the write filters the target by literal `run_id` and `matcher`
predicates, for example in the MERGE condition or through a partition-scoped
overwrite. Write mode `merge` and the write method stay with Member 2.
HadoopCatalog commits rely on an atomic rename, which HDFS provides, but their
behavior under concurrent writers is unverified on Dataproc. *[Open (Member 1)]*

A task selects its matcher with an optional `--matcher {lsh,keyword,exact}`
flag; without it, `run.py` runs all three in turn, so the PLAN CLI
(`--config`, `--run-id`) still works. Each matcher filters its write by
literal `run_id` and `matcher` and replaces only its own slice.
*[Decided (Member 2)]* (Issue #6; see `stages/match/README.md`). The exact
baseline runs on a deterministic job sample (`matching.baseline_job_sample`).
*[Decided (Member 2)]*

## 5. Stages

### 5.1 Ingest (Member 1)

- **Reads:** `app.candidates`, `app.jobs` (PostgreSQL, read-only role);
  `lake.ingestion_state`. *[PLAN]*
- **Writes:** `lake.candidates`, `lake.jobs` (source fields plus `ingested_at`
  and `run_id`, partitioned by category), `lake.ingestion_state` (`table_name`,
  `watermark`). *[PLAN]*
- **Step order,** per source table, serialized: *[Decided (Member 1)]*
  1. Capture one upper bound at attempt start with a 60-second safety lag and
     keep it fixed for the attempt.
  2. Read the inclusive window `[watermark − 300 s, upper_bound]` over Spark
     JDBC; with no state row, read all rows through the upper bound.
  3. `MERGE INTO` the raw table by source ID, keeping soft-deleted rows,
     never overwriting a newer `updated_at` with an older replayed row, and
     failing on conflicting payloads at an equal timestamp.
  4. Commit the raw table, then advance that source's watermark in a separate
     commit. Never advance after a failed merge and never regress.
  5. Append the ingest manifest event.
- **Rerun/retry:** retries reuse the logical `run_id` with a new attempt start.
  A failure between the raw commit and the watermark advance is repaired by
  replaying through the same idempotent ID merge. A failure in one source table
  does not roll back its peer's commit. *[Decided (Member 1)]*
- **Manifest event:** `stage = 'ingest'`, `input_snapshot_id` null.
  *[Proposed — confirm with all stage owners]*
- **Limits:** timestamp ingestion assumes disciplined `updated_at` values and
  bounded late commits; it is not proven change data capture and cannot see hard
  deletes. *[Decided (Member 1)]*

### 5.2 Features (Member 2)

- **Reads:** `lake.candidates`, `lake.jobs`. **Writes:**
  `lake.candidate_features`, `lake.job_features` (`id`, `skills`,
  `extraction_confidence`, `unmapped_text_ratio`, `text_length`, `embedding`,
  `model_version`, `run_id`). *[PLAN]*
- **Fixed behavior:** embeddings from initial `all-MiniLM-L6-v2`, normalized and
  384-dimensional, computed with `mapInPandas` across executors with the model
  loaded once per executor, never in a driver-side Python loop. *[PLAN]*
- **Step order:** read raw tables at a pinned snapshot, extract and embed, write
  features keyed by `(run_id, id)`, append the event. Key *[Proposed — confirm
  with Members 1 and 2]*; pinning *[Proposed — confirm with Members 1 and 2]*.
- **Rerun/retry:** a retry under the same `run_id` must not duplicate rows;
  feature inputs and outputs are tagged in Iceberg per run. Each feature table
  commits separately using row-level MERGE. A retry reuses pinned inputs and
  skips committed outputs. Feature completion is published through the manifest.
- **Manifest event:** `stage = 'features'`, `input_snapshot_id` the raw
  candidates snapshot. *[Decided (Members 2 and 3)]* ([issue #39](https://github.com/swati68/PrismaLake/issues/39)).

### 5.3 Match (Member 2)

- **Reads:** the feature tables, plus raw experience and deletion metadata
  through the agreed table-based interface. *[PLAN]* for feature input; the
  metadata join of feature `id` to raw IDs at recorded snapshots is *[Proposed —
  confirm with Members 1 and 2]*.
- **Writes:** `lake.matches` (`run_id`, `job_id`, `candidate_id`, `matcher`,
  component scores, `final_score`, `score_low`, `score_high`, `rank`,
  `computed_at`). *[PLAN]*
- **Fixed behavior:** LSH (Spark MLlib), keyword and exact matchers behind one
  interface; top 50 per job; scores in 0–1; weights from config; deleted
  records never matched; the formula and uncertainty method are documented by
  Member 2. *[PLAN]*
- **Step order:** read features at a pinned snapshot, generate and score
  candidate pairs with the selected matcher, rank, write the task's own
  `(run_id, matcher)` slice, append the event. Slice rule *[Proposed by Member 3
  — confirm with Members 1 and 2]*. Per-matcher top 50 with contiguous ranks and
  candidate-ID tie break is *[Proposed — confirm with Members 2 and 3]*.
  Parameters, formula, weights (`matching.weights` is null today), missingness
  and range construction are *[Open (Member 2)]*.
- **Rerun/retry:** a retry replaces only its own slice in one Iceberg commit and
  never touches another matcher's rows. The match commit records completion in
  its snapshot summary, including for an empty slice. A retry repairs a missing
  manifest event or returns if success is already recorded. Use a new run ID
  for recomputation. Serialize concurrent attempts of the same stage or slice.
- **Manifest event:** `stage = 'match'`, one per matcher task,
  `input_snapshot_id` the `candidate_features` snapshot. *[Proposed — confirm
  with all stage owners]* Each event sets `matcher` to its matcher, which
  `log_run(..., matcher=...)` requires for `match` and forbids elsewhere, so
  B3/B4 attribute timing per matcher. *[Decided (Member 3)]* `matcher` is an
  additive extension of the PLAN Section 5 `run_manifest` field list.

### 5.4 Publish (Member 3)

Reads `lake.matches` (LSH only); writes `prismalake.matches` and
`prismalake.published_runs`, which drive `prismalake.latest_matches`. *[PLAN]*
for matches and the view. Full sequence in Section 6. The ledger's
`input_snapshot_id` records the `lake.matches` snapshot S that was published.
*[Decided (Member 3)]* Manifest event: `stage = 'publish'`, with
`input_snapshot_id` also set to S; the meaning of the manifest field stays a
shared convention. *[Proposed — confirm with all stage owners]*

### 5.5 Analyze (Member 3)

- **Reads:** lake tables and `lake.run_manifest`. **Writes:** charts and
  aggregate exports, as Spark jobs plus JupyterHub notebooks. *[PLAN]*
- **Analyses:** information loss by `unmapped_text_ratio`, score-range overlap,
  top-50 share versus pool share per proxy group, semantic versus keyword
  visibility, one anonymized portrait per key finding. *[PLAN]*
- **Entry point:** `analysis/run.py` with the stage CLI, and analysis work
  after publish. *[Decided (Member 3)]* in
  [ADR 2](decisions/0002-analysis-scope.md).
- **Results, rerun behavior, chart tooling:** results go to `prismalake.analysis_*`
  tables, a rerun replaces the run's rows in one transaction, charts use
  matplotlib. *[Decided (Member 3)]* in
  [ADR 5](decisions/0005-analysis-outputs.md). Proxy groups: *[Decided (Member 3)]* in
  [ADR 4](decisions/0004-proxy-groups.md).
- **Manifest event:** `stage = 'analyze'`. *[PLAN]* for the event; its
  `input_snapshot_id` is the `lake.matches` snapshot. *[Decided (Member 3)]* in
  ADR 5 D5.

## 6. Publish: Write–Audit–Publish

The PLAN requires staging, a final swap in one transaction, LSH-only serving,
every match column, the `(job_id, run_id, rank)` index and `latest_matches`.
*[PLAN]* The sequence below is *[Decided (Member 3)]* except where tagged open.

1. Resolve the current snapshot S of `lake.matches` and read it at S, filtered
   to `run_id = r` and `matcher = 'lsh'`.
2. Audit the rows against the contract: all columns present with contract types,
   scores in 0–1, ranks 1–50, `score_low ≤ final_score ≤ score_high`, no deleted
   entities. Any failure stops the run before PostgreSQL is touched.
3. Compute `row_count` and `content_sha256` over the audited rows.
4. Look up r in `prismalake.published_runs`:
   - same digest: already published, nothing to write; go to step 7;
   - different digest: fail, because published content is immutable;
   - absent: continue.
5. Bulk-write the rows over Spark JDBC into a staging table in `prismalake` that
   the application never reads, each tagged with a new `attempt_id`.
6. In one PostgreSQL transaction: take a lock that serializes publishers, then
   repeat the step 4 check under the lock, insert this attempt's staged rows into
   `prismalake.matches`, insert the `published_runs` row (its `published_at` is
   the publication time taken after the lock is acquired), delete every staged
   row of r and commit. `latest_matches` switches to r atomically at commit;
   readers see either the previous run or all of r, never a partial run. If
   the re-check under the lock finds r already published, the transaction
   inserts nothing, deletes r's staged rows and commits, and the flow goes to
   step 7: a same digest is the no-op path (`SUCCEEDED`), a different digest
   is rejected (`FAILED`). If the inserted row count differs from the audited
   `row_count`, the transaction rolls back and the attempt fails; the attempt
   then deletes its own staged rows. Overlapping attempts never touch each
   other's staged rows ([ADR 1](decisions/0001-publication.md) D1).
7. Append a `SUCCEEDED` or `FAILED` publish event to `lake.run_manifest`. A
   crash after step 6 commits but before this append is repaired by rerunning
   publish: step 4 takes the no-op path and the rerun appends the event.
8. The application queries, for example,
   `SELECT ... FROM prismalake.latest_matches WHERE job_id = ... ORDER BY rank`,
   served by the `(job_id, run_id, rank)` index. B5 measures this latency with
   Member 1. *[PLAN]*

PostgreSQL and the Iceberg manifest are separate systems. There is no
distributed transaction and no exactly-once claim: the transaction in step 6 is
atomic within PostgreSQL, and steps 4 and 7 make the cross-system sequence safe
to retry.

### Decided by Member 3

*[Decided (Member 3)]* The publication ledger `prismalake.published_runs` keeps
exactly its five current fields:

| Field | Purpose |
| --- | --- |
| `run_id` | Identity of the published run and join key to `prismalake.matches` and `lake.run_manifest` |
| `published_at` | UTC publication time, taken after the publisher lock is acquired; orders runs to select the latest |
| `row_count` | Completeness check of what was published; input to B5 and the report |
| `input_snapshot_id` | Lineage to the `lake.matches` Iceberg snapshot that was published |
| `content_sha256` | Digest of the published rows; distinguishes a harmless retry from conflicting content |

- **No `status` column.** Every row is a publication by definition; failures
  belong to `lake.run_manifest`. A status column would require updates to an
  append-only ledger (the serving writer has no UPDATE, DELETE or TRUNCATE on
  it) and a status filter in the view.
- **Immutable and retained.** A published run is never modified or deleted, and
  earlier runs stay in `prismalake.matches`. A recomputation uses a new
  `run_id`. This is publisher policy: database privileges make only the
  `published_runs` ledger append-only (`infrastructure/init-postgres.sh`
  revokes UPDATE, DELETE and TRUNCATE on the ledger only), and the serving
  writer still holds UPDATE and DELETE on `prismalake.matches`.
- **Retry semantics.** Republishing a run with the same digest is a no-op;
  different content under an already published `run_id` is rejected.
- **Latest.** The latest run is the one with the highest
  `(published_at, run_id)`, as the current view definition orders it.
  `published_at` is the publication time read inside the locked transaction
  with PostgreSQL `clock_timestamp()`, not the transaction-start `now()`, so a
  later-committing run cannot carry an earlier timestamp.

### Publication items decided in ADR 1

*[Decided (Member 3)]* in [ADR 1: Publication](decisions/0001-publication.md):
the shared staging table `prismalake.matches_staging` and its cleanup (D1), the
`SHARE ROW EXCLUSIVE` lock on `prismalake.matches` (D2), failing the
audit on a run with zero LSH rows (D3), auditing deletions against the current
raw tables without filtering rows (D4), the audit rules (D5) and the scalable
`content_sha256` algorithm in `common/digest.py` (D6).

### Open publication items

*[Open (Member 3)]*, with the members named:

- Post-publication deletion visibility, bounded by the refresh interval (with
  Member 1, [#31](https://github.com/swati68/PrismaLake/issues/31)).
- Refresh interval for publication (with Member 1).
- Whether a recomputation under a new `run_id` reruns every stage or reuses
  earlier upstream outputs (with Members 1 and 2).

## 7. Failure and retry summary

| Stage | Failure point | State left behind | How a rerun recovers |
| --- | --- | --- | --- |
| Ingest | JDBC read or merge fails | Raw table and watermark unchanged | Rerun replays the same window *[Decided (Member 1)]* |
| Ingest | After raw commit, before watermark advance | Raw rows merged, watermark old | Replay merges idempotently by ID, then advances *[Decided (Member 1)]* |
| Ingest | One source table fails, its peer committed | Peer's raw and state advanced | Rerun repeats only the failed source's window *[Decided (Member 1)]* |
| Features | Before the feature commit | No new rows for r | Rerun writes the outputs *[Proposed — confirm with Member 2]* |
| Features | After commit, before manifest append | Rows for r, no event | Rerun must not duplicate rows; method *[Open (Member 2)]* |
| Match | One matcher task fails | Other slices intact | Rerun that task only; it replaces its own slice *[Proposed — confirm with Members 1 and 2]* |
| Match | Concurrent commit conflict | Losing commit not applied | Iceberg retries the commit or the task reruns; HDFS concurrency unverified *[Open (Member 1)]* |
| Publish | Audit fails | Nothing in PostgreSQL; `FAILED` event | Nothing was published *[Decided (Member 3)]*; fix upstream and rerun, under r or a new `run_id` per the immutable-run convention *[Proposed — confirm with all stage owners]* |
| Publish | JDBC staging write fails | Partial staging rows of that attempt, invisible to the app | The attempt deletes its own staged rows; a rerun stages as a new attempt, and the swap deletes all of r's staged rows once r publishes (ADR 1 D1) *[Decided (Member 3)]* |
| Publish | Transaction fails or aborts | PostgreSQL rolls back; previous run still latest | Rerun from step 4 *[Decided (Member 3)]* |
| Publish | After commit, before manifest append | Run published, no event | Rerun takes the same-digest no-op path and appends the event *[Decided (Member 3)]* |
| Publish | Different digest for a published `run_id` | Published run unchanged; `FAILED` event | Use a new `run_id` *[Decided (Member 3)]* |
| Analyze | Any failure | None: results are written in one transaction at the end | *[Decided (Member 3)]* in ADR 5 D2 |
| Any | Hard process death | Possibly no manifest event | Absence is not success; rerun *[Proposed — confirm with all stage owners]* |

## 8. Open questions

| Question | Owner |
| --- | --- |
| Resolved: optional `--matcher` CLI flag; none = all three | Member 2 (decided) |
| Confirm three matcher tasks and the one-slice-per-task write rule | Members 2 and 1 |
| Resolved: `lake.matches` partitioned by `(run_id, matcher)`; manifest `matcher` column attributes match events | Member 3 (decided) |
| Resolved: slice writes filter by literal `run_id` and `matcher` | Member 2 (decided) |
| HadoopCatalog concurrent commits on HDFS (atomic rename relied on, unverified on Dataproc) | Member 1 |
| Resolved: exact and keyword use the lowest-`xxhash64(job_id)` sample of `matching.baseline_job_sample` jobs | Member 2 (decided) |
| `run_id` format and generation; schedule interval, retries and backfills | Member 1 |
| Whether a new `run_id` reruns all stages or reuses upstream outputs | Members 1, 2 and 3 |
| Features: incremental versus full recomputation; features for deleted records | Member 2 |
| Snapshot pinning and table-based metadata access for matching | Members 1 and 2, with Member 3 |
| Manifest status vocabulary, attempt identity and `input_snapshot_id` meaning | All members |
| Include `matcher` in the manifest attempt identity, now `(run_id, stage, started_at)` | All members |
| Resolved: staging table, publisher lock, scalable digest ([ADR 1](decisions/0001-publication.md)) | Member 3 (decided) |
| Resolved: deletion check at publication ([ADR 1](decisions/0001-publication.md)); open: post-publication visibility ([#31](https://github.com/swati68/PrismaLake/issues/31)) | Member 3 with Member 1 |
| Resolved: empty-run policy ([ADR 1](decisions/0001-publication.md)); open: refresh interval | Member 3 with Member 1 |
| Resolved: analyze entry point ([ADR 2](decisions/0002-analysis-scope.md)); open: place in the DAG, outputs and rerun behavior | Member 3 with Member 1 |
