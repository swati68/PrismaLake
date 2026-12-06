# 5. Analysis outputs: PostgreSQL tables, charts and measures

- **Status:** Accepted
- **Date:** 2026-12-06
- **Decided by:** Member 3 (Ashley Goluoglu), owner of `analysis/`
- **Feature:** analysis (`analysis/`)

## Context

The PLAN says the analyze stage writes "charts, aggregate exports" and leaves
the format, the chart library and the measure definitions open.
[ADR 2](0002-analysis-scope.md) D4 deferred the chart library to the analysis
batch. [Run lifecycle](../run-lifecycle.md) §5.5 left the export location, the
rerun behavior and the manifest `input_snapshot_id` open. PrismaLake's purpose
is to return results to PostgreSQL as ordinary tables, so analysis results
should come back the same way the matches do.

## Decisions

### D1. Results go to PostgreSQL tables in the `prismalake` schema

`analysis/run.py` computes every measure in Spark and writes the results to
new tables in the serving schema, keyed by `run_id`:

| Table | One row per |
| --- | --- |
| `prismalake.analysis_runs` | analyzed run: snapshots, thresholds, profile-length edges and their source, model version, `is_synthetic`, slots outside the pool |
| `prismalake.analysis_information_loss` | run, proxy, proxy group: `unmapped_text_ratio` quantiles |
| `prismalake.analysis_loss_histogram` | run, proxy, proxy group, bin |
| `prismalake.analysis_visibility` | run, matcher, proxy, proxy group |
| `prismalake.analysis_matcher_shift` | run, proxy, proxy group |
| `prismalake.analysis_score_range_overlap` | run, matcher, rank |
| `prismalake.analysis_experience_by_english` | run, experience group, English level |
| `prismalake.analysis_suppressed_groups` | run, proxy, suppressed group (ADR 4 D2.5), with `is_left_out` (false: merged into "other"); no counts |
| `prismalake.analysis_stage_timings` | `lake.run_manifest` event of the run (for B2) |

The schemas live in `contracts/schemas/` like every other table, and
`scripts/render_contracts.py` generates their SQL. The tables are new; no
existing table, field or producer changes. Anyone can download a CSV from them
with `\copy` or any PostgreSQL client.

**Why:**
- The PLAN's loop ends in PostgreSQL. Analysis results are pipeline output
  like matches, so applications and teammates read them with plain SQL.
- One copy of the results: charts, notebooks and CSV downloads all read the
  same rows.
- Files on HDFS would be reachable only from the cluster.

### D2. Bounded rows, written in one transaction per run

Every result table has a row count bounded by the number of proxy groups,
matchers and ranks (about 50 × 3 for overlap, a few hundred for the rest),
never by the number of candidates, jobs or matches. The Spark job aggregates
on the executors. Only these bounded rows reach the driver, which writes
them with `psycopg` in one transaction:

1. take a transaction-scoped advisory lock on the `run_id`;
2. delete the run's rows from every analysis table;
3. insert the new rows;
4. commit.

A rerun of the same `run_id` replaces the run's results as a whole; readers
see either the old set or the new set, never a mix. Unlike published matches,
analysis results are not immutable: a rerun with corrected thresholds is a
new analysis of the same published data.

**Why not Spark JDBC writes:** a JDBC write from the executors is one
transaction per partition, so a failure can leave some tables written and
others not. With bounded rows, a driver-side transaction costs nothing that
grows with the data, and it keeps the run atomic.

### D3. Charts with matplotlib, from the PostgreSQL tables

`analysis/charts.py` reads the D1 tables for a `run_id` and renders static
SVG and PNG figures with matplotlib. It does not use Spark, so Dataproc needs
no chart library and figures can be redrawn on a laptop or JupyterHub without
rerunning the analysis. A figure from a run with `is_synthetic = true` carries
the caption "Synthetic fixture data — not a finding."

**Why matplotlib:** the report and slides need static figures; matplotlib
writes SVG, PNG and PDF without a browser and is preinstalled on JupyterHub.
Plotly and Altair need a headless browser or an extra renderer for static
files. Seaborn adds a dependency for defaults we can set ourselves.

### D4. Score-range overlap: adjacent ranks and rank 1

PLAN §10 asks how often top-ranked candidates' score ranges overlap. For each
matcher, job and rank *k*, the analysis records two facts:

- **Adjacent overlap:** the range at rank *k* overlaps the range at rank
  *k* + 1. Then the order of these two candidates is not a real difference.
- **Overlap with rank 1:** the range at rank *k* overlaps the range at rank 1.
  The deepest rank that still overlaps rank 1 shows how many candidates are
  statistically tied with the top.

Two ranges `[low_a, high_a]` and `[low_b, high_b]` overlap when
`low_a <= high_b` and `low_b <= high_a`; touching ends count as overlap. The
table stores, per matcher and rank, the number of jobs and how many of them
overlap; shares are computed when charting.

**Scaling:** a window partitioned by `(matcher, job_id)` and ordered by rank
holds at most 50 rows per key, so executor memory per key stays constant at
any data size. The output has at most 3 × 50 rows.

### D5. Manifest `input_snapshot_id` is the `lake.matches` snapshot

The analyze event in `lake.run_manifest` records the `lake.matches` snapshot,
as publish does. `prismalake.analysis_runs` records the snapshot of every
table the run read.

**Why:** the manifest has one snapshot field; matches are the input that
defines what was ranked, and using the same table as publish lets a reader
check that analysis and publication saw the same matches.

### D6. A run is synthetic unless its data shows it is real

`prismalake.analysis_runs.is_synthetic` is true when any of these holds:

- `scale.factor > 1` (a 10x or 100x run of generated data);
- the run's `lake.candidate_features` rows have no non-null `model_version`;
- any of the run's `model_version` values starts with `synthetic-` (the
  committed fixtures use `synthetic-onehot-fixture-v1`);
- the `run_id` starts with `fixture-`.

The rule fails closed: a run counts as real only when every signal agrees.
The `model_version` signal is the primary one, because CI analyzes the fixture
data as `ci-<id>` and a name prefix is a convention nothing enforces. The
`fixture-` prefix stays as a second signal.

**Why:** the features record which model produced them, so the data itself
says whether its scores are synthetic. A feature producer that writes
generated or stand-in embeddings marks them with the `synthetic-` prefix.
Features that name no model cannot show they are real, so their figures carry
the synthetic caption rather than appear as findings.

## Consequences

- ADR 2 D4 is settled: the chart library is matplotlib.
- Run lifecycle §5.5 open items (export location, rerun behavior, chart
  tooling, `input_snapshot_id`) are settled here.
- `requirements.lock` gains matplotlib and its pinned dependencies.
- Known limitation: `lake.jobs` is read at its current snapshot, because no
  stage records the jobs snapshot it read. If jobs are ingested after the
  run, `job_share` in `prismalake.analysis_visibility` can drift from the
  jobs the run matched. `analysis_runs.jobs_snapshot_id` records the
  snapshot that was read.
- The serving writer role already has `INSERT`/`DELETE` on new `prismalake`
  tables through its default privileges.

## References

- [PLAN](../PLAN.txt) §10; [ADR 2](0002-analysis-scope.md);
  [ADR 4: Proxy groups](0004-proxy-groups.md);
  [how analysis works](../how-analysis-works.md)
- PostgreSQL documentation,
  [Advisory locks](https://www.postgresql.org/docs/16/explicit-locking.html#ADVISORY-LOCKS)
