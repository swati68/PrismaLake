# Analysis and report figures

Supplement the root `AGENTS.md`; read both original specifications before work.
Owner: **Member 3 — Ashley Goluoglu**, including report structure and all report charts. Everyone
contributes report sections; Member 1 retains ownership of the benchmark harness.

- Inputs: agreed lake tables and `lake.run_manifest`, read through table
  interfaces without importing stage implementations. Outputs: charts and
  aggregate exports, Spark analysis jobs, and NYU JupyterHub notebooks. Analysis
  must run on fixtures; record its stage timing/counts per the PLAN. Its entry
  point is `analysis/run.py` with the stage CLI
  ([ADR 2](../docs/decisions/0002-analysis-scope.md)).
- Analyze information loss by `unmapped_text_ratio`, overlapping score ranges, each
  group's share of top-50 slots versus the candidate pool, and visibility gains
  or losses between semantic and keyword matchers. Trace one anonymized
  individual for every key finding.
- Proxies and their groups (experience, category, profile length, English
  level) are defined in [ADR 4](../docs/decisions/0004-proxy-groups.md), with
  the reasons in [how analysis works](../docs/how-analysis-works.md). Djinni
  has no demographic data. Disclose
  single-country/IT-only limits; do not present proxies as demographic labels.
- Chart actual benchmark evidence: Member 1 owns B1/B2/B3 and the harness;
  Member 2 owns B4; Members 1 and 3 share B5. Do not duplicate their harnesses or
  change scoring, extraction, publication, or raw tables to fit a visualization.
- Record run IDs, snapshots, dataset/config/model versions, counts, and relevant
  environment details. Distinguish actual measurements from planned capability,
  synthetic scale data, cached embeddings, extrapolation, or failed runs.
- Preserve uncertainty, missingness, and individual context in reporting.
  Commit only anonymized fixtures and reviewed aggregate exports/figures;
  notebooks must not leak source profiles, credentials, or local connection URLs.
  Depend on shared contracts/config/helpers and request upstream changes through
  the affected owners. Chart tooling is not finalized by the PLAN.

Implemented: `analysis/run.py` (Spark, stage CLI) computes information loss,
visibility, matcher shift, score-range overlap and the experience × English
cross per proxy group, and writes them to the analysis tables in one transaction
([ADR 5](../docs/decisions/0005-analysis-outputs.md)); `analysis/charts.py`
renders the report figures from those tables. See [README](README.md).
All fixture scores/embeddings are synthetic and must not be reported as findings;
fixture runs are marked `is_synthetic`. Notebooks, portraits and actual
humanist results do not exist yet.
