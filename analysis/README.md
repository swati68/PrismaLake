# Analysis

Computes the PLAN §10 Data Humanism measures for one run, per proxy group, and
writes them to the analysis tables in PostgreSQL. The rules come from
[ADR 4: Proxy groups](../docs/decisions/0004-proxy-groups.md) and
[ADR 5: Analysis outputs](../docs/decisions/0005-analysis-outputs.md); the
reasoning is in [How analysis works](../docs/how-analysis-works.md).

## Run

```sh
spark-submit analysis/run.py --config conf/<env>.yaml --run-id <id>
```

Locally, inside the `spark` container, pass the jars as for publish until PR #29
merges:

```sh
docker compose exec -T spark spark-submit \
  --jars /opt/prismalake/jars/iceberg-spark-runtime-3.5_2.12-1.8.1.jar,/opt/prismalake/jars/postgresql-42.7.5.jar \
  analysis/run.py --config conf/local.yaml --run-id fixture-v1
```

It prints one JSON line: `run_id`, `input_snapshot_id` (the `lake.matches`
snapshot), `pool_candidates` and `rows_written`, and appends one `analyze`
event to `lake.run_manifest`. A rerun replaces the run's rows in every
analysis table in one transaction.

## What it reads and writes

Reads `lake.candidates`, `lake.jobs`, `lake.candidate_features`,
`lake.matches` and `lake.run_manifest`; features, matches and manifest events
are limited to the run. `lake.candidates`, the pool (ADR 4 D2.2), is read at
the snapshot the run's features read: the `input_snapshot_id` of the run's
latest succeeded `features` event in `lake.run_manifest`. Without such an
event (the fixture lake, and any run before the features stage exists) it is
read at its current snapshot, and `analysis_runs.candidates_snapshot_source`
says `current` instead of `features_event`. `lake.jobs` is always read at its
current snapshot, because no stage records the jobs snapshot it read. The
other inputs are read at their current snapshot, pinned once at the start.

| Table | One row per |
| --- | --- |
| `prismalake.analysis_runs` | run: snapshots, settings, profile-length edges and their source, `is_synthetic` |
| `prismalake.analysis_information_loss` | proxy group: `unmapped_text_ratio` quantiles and mean |
| `prismalake.analysis_loss_histogram` | proxy group and ratio bin |
| `prismalake.analysis_visibility` | matcher and proxy group: pool share, slot share, visibility; job share for categories |
| `prismalake.analysis_matcher_shift` | proxy group: candidates in some top 50 with `lsh` only, `keyword` only, both, neither |
| `prismalake.analysis_score_range_overlap` | matcher and rank |
| `prismalake.analysis_experience_by_english` | experience group and English level (empty if any cell is under the minimum) |
| `prismalake.analysis_suppressed_groups` | proxy group not shown under its own label: `is_left_out` false if merged into `other`, true if its whole proxy is left out; no counts |
| `prismalake.analysis_stage_timings` | the run's `lake.run_manifest` events (B2) |

Small proxy groups (ADR 4 D2.5, amended): before any measure, every group
under `min_group_size` is relabeled `other`; if `other` is then still under
the minimum, the smallest shown group joins it, until `other` reaches it. A
proxy that cannot reach it is left out. So every shown group has at least
`min_group_size` candidates and a proxy's shown groups sum to
`analysis_runs.pool_candidates`; no subtraction recovers a hidden group. The
experience × English cross uses the original labels and is shown only if
every cell meets the minimum.

No table holds candidate or job IDs or source text. Download one as CSV with
any PostgreSQL client, for example:

```sh
docker compose exec -T postgres psql -U postgres -d prismalake \
  -c "\copy (SELECT * FROM prismalake.analysis_visibility WHERE run_id = 'fixture-v1') TO STDOUT WITH CSV HEADER"
```

## Charts

```sh
docker compose exec -T spark pl-python analysis/charts.py --config conf/local.yaml --run-id fixture-v1 --out /tmp/figures
```

Reads the run's analysis tables (no Spark) and writes SVG and PNG figures with
matplotlib: information loss, visibility, matcher shift, score-range overlap
and stage runtime (latest succeeded attempt per stage). A run marked
`is_synthetic` carries the caption "Synthetic fixture data — not a finding."
Colors follow the dataviz reference palette in fixed matcher order (`lsh`
blue, `keyword` orange, `exact` aqua); marker shapes and a legend also carry
identity. The repository is mounted read-only in the container, so write
figures to a container path and copy them out. Commit only reviewed figures.

## Settings

`analysis:` in `conf/base.yaml`: `min_group_size`, `category_min_share`,
`experience_edges`, `profile_length_edges`, `quantile_relative_error`,
`loss_bin_width`. Leave `profile_length_edges` null until the 1x run, then copy
the edges it records in `prismalake.analysis_runs`; a 10x or 100x run without
them fails before reading data or logging an event (ADR 4 D5).

## Scaling

Every measure is a Spark aggregation on the executors. The shuffles are the
joins of matches and features with the proxy groups, one grouping of matches by
candidate for the matcher shift, and one window per job (at most 50 rows) for
score-range overlap. Only bounded rows reach the driver: one per proxy group,
matcher or rank, plus a few counts.

## Tests

```sh
docker compose exec -T spark pl-python -m pytest analysis/tests -p no:cacheprovider
```
