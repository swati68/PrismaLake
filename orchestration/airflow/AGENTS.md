# Airflow orchestration

Supplement the root `AGENTS.md`; read both original specifications before work.
Owner: **Member 1 — Swati Singh**, who owns all `orchestration/` and the plain Dataproc run script.

- Coordinate ingest → features → match → publish using each stage's documented
  CLI, config, and `run_id`. The features stage contains extraction and embedding;
  do not introduce separately implemented stages from the proposal's shorthand.
- Inputs: configured environment, stage entry points, agreed table contracts,
  and run identifiers. Outputs: ordered stage execution; stages themselves own
  their data writes and `lake.run_manifest` records.
- Keep DAGs thin: no extraction, scoring, SQL schema creation, publication
  transactions, or embedded stage business logic. Do not import stage core code.
- Support scheduling, backfills, and late arrivals using safely rerunnable stages.
  Coordinate retry/failure/success semantics and serving visibility with owners;
  the PLAN does not specify schedule intervals or deployment details.
- Use injected local/Dataproc/Supabase configuration and private credentials.
  Depend on `common/` infrastructure and existing stage CLIs, without modifying
  another member's implementation to accommodate the DAG.
- Integrate a fixture tracer bullet locally and on Dataproc, then the planned
  full fixture CI run. Report unimplemented or unexecuted checks explicitly.

Compose now supplies healthy Airflow webserver/scheduler services with
LocalExecutor, PostgreSQL metadata, an isolated Spark runtime and persistent
warehouse/log volumes. Future thin tasks can invoke `spark-submit` in this image.
No DAGs or stage business logic exist. Read `README.md` and
`contracts/ASSUMPTIONS.md` for setup and run/retry conventions.
