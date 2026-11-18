# Publishing

Supplement the root `AGENTS.md`; read both original specifications before work.
Owner: **Member 3**. Serve lake-computed rankings as ordinary PostgreSQL results.

- Input: `lake.matches`; filter to the **LSH** matcher only. Develop against a
  fixture matches table independently of Member 2's implementation.
- Output: `prismalake.matches`, indexed on `(job_id, run_id, rank)`, and the
  `prismalake.latest_matches` view for the latest successful run; append stage
  timing and row counts to `lake.run_manifest`.
- Section 5 is authoritative: retain every match field, including matcher and
  uncertainty bounds. Serving DDL and the required latest view now exist. Review
  `contracts/ASSUMPTIONS.md`: the current successful-run ledger, immutable-run
  convention, latest/empty-run policies and digest are shared development
  proposals, not evidence of Member 3's approval or a completed publisher.
- Write through a staging table and swap to final in a **single transaction**.
  Member 3 chooses the compliant swap, serialization and recovery implementation.
  Confirm the provisional support-ledger/digest/interface policies with affected
  owners before freeze. Keep the latest view valid and avoid exposing partial
  results; do not rebuild scoring here.
- Depend on `common/`, config, and `contracts/`; no imports from matching code.
  Write credentials are scoped to `prismalake`; do not alter `app` source tables
  or lake features. Coordinate shared helper changes with Member 1.
- Own example app queries and B5 serving-latency checks with Member 1. Future
  `run.py`, `core.py`, README, and fixture tests follow the root CLI and validate
  columns, LSH-only publication, reruns, transaction failure, and the latest view.

Shared lake match/serving fixtures, DDL and utilities exist; follow
`README.md` for loading/testing commands. Direct fixture bootstrap is not a publishing stage.
No actual staging/swap, JDBC publication or recovery algorithm is implemented.
