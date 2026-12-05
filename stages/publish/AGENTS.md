# Publishing

Supplement the root `AGENTS.md`; read both original specifications before work.
Owner: **Member 3 — Ashley Goluoglu**. Serve lake-computed rankings as ordinary
PostgreSQL results.

- Input: `lake.matches`; filter to the **LSH** matcher only. Develop against a
  fixture matches table independently of Member 2's implementation.
- Output: `prismalake.matches`, indexed on `(job_id, run_id, rank)`, and the
  `prismalake.latest_matches` view for the latest successful run; append stage
  timing and row counts to `lake.run_manifest`.
- Section 5 is authoritative: retain every match field, including matcher and
  score ranges. Serving DDL and the required latest view now exist.
- Follow the Write–Audit–Publish sequence in
  [docs/run-lifecycle.md](../../docs/run-lifecycle.md). Decided by Member 3:
  "published" means visible through `latest_matches`, distinct from succeeded;
  `prismalake.published_runs` keeps exactly `run_id`, `published_at`,
  `input_snapshot_id`, `row_count` and `content_sha256`, with no status column;
  published runs are immutable and retained, and a recomputation uses a new
  `run_id`; a same-digest retry is a no-op and different content under a
  published `run_id` is rejected; latest is the highest
  `(published_at, run_id)`.
- Write through a staging table and swap to final in a **single transaction**.
  [ADR 1: Publication](../../docs/decisions/0001-publication.md) decides the
  staging table, publisher lock, empty-run policy, deletion audit, audit rules
  and the `common/digest.py` digest. Still open: post-publication deletion
  visibility and refresh interval (#31, with Member 1) and recompute scope.
  Keep the latest view valid and avoid exposing partial results; do not
  rebuild scoring here.
- Depend on `common/`, config, and `contracts/`; no imports from matching code.
  Write credentials are scoped to `prismalake`; do not alter `app` source tables
  or lake features. Coordinate shared helper changes with Member 1.
- Own example app queries and B5 serving-latency checks with Member 1. Future
  `run.py`, `core.py`, README, and fixture tests follow the root CLI and validate
  columns, LSH-only publication, reruns, transaction failure, and the latest view.

Shared lake match/serving fixtures, DDL and utilities exist; follow
`README.md` for loading/testing commands. Direct fixture bootstrap is not a
publishing stage.
The stage is implemented in `run.py`, `core.py` and `serving.py`; see this
directory's [README](README.md). Its swap locks `prismalake.matches`, because
the serving writer cannot take that lock mode on the append-only ledger.
