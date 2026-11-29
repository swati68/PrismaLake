# Ingestion

Run from the repository root in the configured Spark runtime.

```sh
spark-submit stages/ingest/run.py --config conf/local.yaml --run-id ingest-example
```

The CLI reads PostgreSQL through the source role and initializes the configured
Iceberg lake from the frozen DDL. The local default is
`file:///warehouse/local/source`. Use an empty warehouse for first-load testing.
Existing incompatible schemas and partition specs are rejected before writes.

- Each attempt captures the source database clock once. The upper watermark is
  that clock minus the configured safety lag (60 seconds by default).
- The initial read includes every row through the upper bound. Later reads
  include both ends of `[watermark - lookback, upper]` (300-second default
  lookback). A regressed upper bound fails the attempt.
- The raw merge uses source IDs, keeps soft-deletion tombstones, and writes
  only new IDs or newer timestamps. Equal timestamps with different source
  payloads fail. Replayed identical or older rows keep their original
  `ingested_at`, `run_id`, and raw snapshot.
- Each raw commit precedes its own watermark commit. If a watermark write fails
  after a raw commit, retry with the same logical run ID. The replay leaves the
  raw rows intact and advances the watermark. A retry captures a new upper bound
  and writes a separate terminal event.
- `rows_in` counts JDBC rows read, including replays. `rows_out` counts inserted
  or updated raw rows from completed commits, including commits before a later
  failure. Ingest events leave `matcher` and `input_snapshot_id` null.

Use a single writer for a lake across schedules, backfills, and manual runs. A
PostgreSQL session advisory lock rejects overlap among CLI invocations using the
same source database and warehouse URI/state mapping. Use a consistent URI and
mapping across writers. Exclusive scheduling is still needed across separately
configured databases or if a lock connection fails during an Iceberg commit.
Timestamp capture assumes source changes advance `updated_at`, deletions are
soft, and late commits stay within the configured replay window.

## Recover an unconfirmed manifest write

The command fails when it cannot confirm the required terminal event. Its
driver diagnostic contains the logical run ID, UTC `started_at`, work `status`,
counts, and `manifest_write_confirmed=false`. A successful work status means
the business logic returned. Inspect Iceberg to find out whether the terminal
row committed. Use the original profile and warehouse overrides:

```sh
pl-python -m scripts.run_pipeline --config conf/local.yaml \
  --utility inspect-lake --run-id inspect-ingest-recovery
```

Compare `run_id` and `started_at` with the diagnostic. Inspect the raw snapshots
and both watermarks. If the event exists, retain it. If the manifest write
failed, fix the underlying failure and retry the stage with the original ID:

```sh
pl-python -m scripts.run_pipeline --config conf/local.yaml \
  --stage ingest --run-id ingest-example
```

On Dataproc use `"$PYSPARK_DRIVER_PYTHON"` and the original remote profile in
both commands. Retry through the same CLI, with the same warehouse, after
ensuring the first process exited. A retry uses a new attempt timestamp. It
replays the configured window and preserves committed raw rows and their
snapshots when the source is unchanged. Retain the original driver log, and
exclude a run with missing attempt evidence from performance comparisons.

To run tests in a local Compose project, use the pinned runtime and an initialized
PostgreSQL service. The ingestion suite uses a dedicated temporary PostgreSQL
schema and a temporary Iceberg warehouse.

```sh
docker compose exec -T spark pl-python -m pytest stages/ingest/tests -p no:cacheprovider
```
