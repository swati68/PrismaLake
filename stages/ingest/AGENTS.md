# Ingestion

Supplement the root `AGENTS.md`; read both original specifications before work.
Owner: **Member 1 — Swati Singh**, who also owns `common/`, source schemas, and raw lake tables.

- Input: PostgreSQL `app.candidates` and `app.jobs`, with simulated `updated_at`
  values and soft-deletion flags. Member 1 prepares and loads Djinni source data.
- Output: `lake.candidates` and `lake.jobs` with source fields, `ingested_at`,
  and `run_id`, partitioned by category; `lake.ingestion_state` (`table_name`,
  `watermark`); ingestion timing and counts in `lake.run_manifest`.
- Use Spark JDBC, an `updated_at` watermark, and Iceberg `MERGE INTO`. Preserve
  raw text and deletion state so downstream stages exclude deleted records.
  Reruns must be safe and pick up only changes; demonstrate Iceberg time travel.
- Depend on shared config, Spark session, and table I/O from `common/` and
  schemas from `contracts/`. Connections/catalog/storage/table names come from
  config. Do not import features, matching, or publishing code.
- Section 5 is the schema authority: nullable `english_level` is present. Read
  `contracts/ASSUMPTIONS.md` for inclusive replay windows, timestamp discipline,
  merge-before-watermark commits and bounded-lateness limitations. Do not
  represent simulated timestamps as original source metadata.
- Future files: `run.py`, `core.py`, module README, fixture tests. Follow the
  root stage CLI and test initial load, updates, deletes, reruns, and contracts
  without requiring unfinished downstream stages.
- Synthetic 10x/100x lake generation belongs to Member 1's `scripts/`; label
  those runs as bypassing Postgres. Do not implement another member's stages.

Shared schemas, utilities and source/raw fixtures now exist. Load them using
`docs/team-handoff.md`; no actual ingestion stage is implemented. Do not use
fixture seeding as proof that incremental ingestion or retries work.
