# Match stage (Member 2)

Turns this run's feature tables into ranked `lake.matches` rows, one
`(run_id, matcher)` slice per matcher. See `AGENTS.md` for the module rules.

## Run

```bash
# All three matchers in turn (the plain root CLI):
docker compose exec -T spark spark-submit stages/match/run.py --config conf/local.yaml --run-id <id>
# The serving matcher, as used by the shared runner and Airflow:
docker compose exec -T spark spark-submit stages/match/run.py --config conf/local.yaml --run-id <id> --matcher lsh
```

**Matcher selection (Issue #6):** an optional `--matcher {lsh,keyword,exact}`
flag. Each invocation replaces only its own `(run_id, matcher)` slice in one
Iceberg commit, filtered by literal `run_id` and `matcher`
(`common.tables.replace_rows`), and appends one `match` manifest event with
`matcher` set. Without the flag all three run. The shared runner uses `lsh` explicitly
for serving and accepts the other selectors with `--stage match`.

## Inputs and deletions

Reads `lake.candidate_features` / `lake.job_features` for the run and joins
them to `lake.candidates` / `lake.jobs` for `experience_years`,
`experience_required` and `is_deleted`. Deleted entities are dropped, so they
never appear in matches. All invocations use the four snapshots pinned by
features. The `candidate_features` snapshot is the manifest
`input_snapshot_id`. Standalone local fixture matching can pin seeded feature
tables. Legacy successful runs without tags require four explicit snapshots.

## Matchers (one interface: `matchers/base.py`)

| Matcher | Candidate pairs | Ranked by | Jobs |
|---|---|---|---|
| `lsh` | MLlib `BucketedRandomProjectionLSH` similarity join on embeddings | semantic + skill + experience | all |
| `keyword` | pairs sharing at least one extracted skill | skill + experience (`semantic_score` is null) | baseline sample |
| `exact` | every candidate (evaluation baseline, not production) | semantic + skill + experience | baseline sample |

- LSH settings (`matching.lsh`): `bucket_length` 0.1, `num_hash_tables` 8,
  `max_distance` 1.1 (for unit vectors, distance 1.1 = cosine 0.395), `seed`.
  These are the B4 tuning knobs.
- Baseline sample (`matching.baseline_job_sample`, default 1000): the jobs with
  the lowest `xxhash64(job_id)`, with job ID breaking hash ties. Use the same
  profile for keyword, exact, and analysis. Compare LSH and exact on that
  cohort, and label the LSH timing with the actual number of jobs processed.

## Scoring (weights in `matching.weights`)

| Component | Definition | Null when |
|---|---|---|
| `semantic_score` | max(0, cosine of the two embeddings) | matcher does not use it (keyword) |
| `skill_score` | share of the job's skills the candidate has | the job lists no skills |
| `experience_score` | min(1, candidate years / required years); 1 if nothing required | either value is missing |

Default weights: semantic 0.5, skill 0.3, experience 0.2.
`final_score` = weighted mean of the non-null components the matcher uses
(weights renormalized over what is present), rounded to 6 decimals so reruns
produce identical ties.

## Uncertainty range

`[score_low, score_high]` is a plausible range, **not a calibrated interval**:

- a missing component could be anything in 0-1 (low counts it as 0, high as 1);
- the skill component widens with extraction uncertainty
  c = min(job, candidate `extraction_confidence`):
  `[skill * c, skill + (1 - skill) * (1 - c)]`;
- semantic and experience are exact.

The range always contains `final_score` (bounds are rounded outward).

## Ranking and ties (Issue #8)

Within each `(run_id, job_id, matcher)`: `final_score` descending, then
`candidate_id` ascending; contiguous ranks from 1; top 50 (`matching.top_k`),
no padding when fewer pairs exist. The tie-break is deterministic but
arbitrary; with UUID IDs in real data it favors no group, but it decides who is
visible at the rank-50 cut-off.

## Reruns and computed_at

A completed slice is immutable, including `computed_at`. The Iceberg commit
records completion and counts even for an empty slice. A retry repairs a missing
manifest event without rewriting results. Use a new run ID to recompute.

## Tests

```bash
docker compose exec -T spark pl-python -m pytest stages/match/tests -p no:cacheprovider
```

Covers the formula, ranges, tie rule, top-k, each matcher's pairs, the
`lake.matches` contract (shared validator), deletion exclusion, the
`--matcher` flag and rerun determinism on fixture tables.
