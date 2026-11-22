# Matching

Supplement the root `AGENTS.md`; read both original specifications before work.
Owner: **Member 2 — Sanjana Chaudhary**. Match candidates to jobs at scale and quantify approximation.

- Input: `lake.candidate_features` and `lake.job_features` via agreed contracts.
  The current shared proposal joins feature `id` to raw `candidate_id`/`job_id`
  at recorded snapshots for experience and deletion metadata. Confirm this
  table-based interface with Member 1 and publication freshness with Member 3.
  Read `contracts/ASSUMPTIONS.md`; do not import ingestion code.
- Output: `lake.matches` with run/job/candidate identifiers, matcher label,
  semantic/skill/experience/final scores, `score_low`, `score_high`, `rank`, and
  `computed_at`; stage timing/counts in `lake.run_manifest`.
- `lake.matches` is partitioned by `(run_id, matcher)`; filter each write's
  target by literal `run_id` and `matcher` so Iceberg conflict checks stay
  scoped to the slice. Pass `matcher=` to `common.run_logging.log_run` for
  every match event.
- Produce top 50 per job; scores are 0–1, timestamps UTC, deleted records never
  match. Scoring weights come from config. Document the formula, missing-feature
  handling, and uncertainty-range method. Location is omitted from the MVP.
- Implement MLlib LSH, keyword, and exact strategies under `matchers/` behind
  one interface. Convert stored embedding arrays to Spark ML vectors for LSH.
  Avoid a full production all-pairs cross join; exact is the evaluation baseline.
- Own B4: compare LSH recall@50 against exact and runtime. Preserve strategy
  labels so analysis can compare visibility; only LSH results are published.
- Depend on `common/`, config, and `contracts/`, never on feature-stage code.
  Develop against fixture tables. Coordinate result columns with Member 3,
  including the published-run ledger and immutable output semantics; do not
  implement publication or rewrite another owner's contracts unilaterally.
- Future `run.py`, `core.py`, README, and fixture tests follow the root CLI and
  cover strategy contracts, ranks, score bounds, deletion exclusion, and reruns.

Shared raw/feature/match fixtures, schemas and utilities exist; follow
`README.md` for loading/testing commands. Mock match scores are illustrative contract values.
No matchers or scoring formula are implemented. Member 2 chooses matcher
parameters, scoring, weights, missingness and range methods within PLAN requirements.
Current per-matcher top-50 interpretation, candidate-ID tie ordering, keys and
metadata/snapshot conventions are provisional interfaces, even where shared
validators enforce them today; confirm affected-owner agreement before freeze.
