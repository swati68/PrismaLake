# Shared utility and remote handoff notes

Start with [README](../README.md) for all prerequisite, clone/configure/start,
fixture/test, Airflow, branch/PR and stop/restart commands. Agents follow
[root instructions](../AGENTS.md), the original [PLAN](PLAN.pages) and
[proposal](Project%20Proposal.docx), their module instructions and the decision
status in [ASSUMPTIONS](../contracts/ASSUMPTIONS.md). Swati Singh is Member 1.

## Shared helpers

Use `pl-python` in the container for the isolated Spark/test environment. Ordinary
`python` belongs to Airflow's pinned base environment. `PYTHONPATH=/workspace`
and driver/worker Python paths are set by the image. Update approved dependencies
in `requirements.lock` and rebuild rather than changing running containers.

| Utility | Interface |
| --- | --- |
| Config | `load_config(path, overlays=[])`: inherited YAML, environment values, TLS/HDFS guardrails, redacted repr |
| Table mapping | `table_name(config, logical_name)` |
| Spark | `create_spark(config, app_name)`: Iceberg SQL support, UTC, configured jars/master |
| PostgreSQL | `connect(config, role='source')`, `jdbc_options(config, role)`; `serving` for results, `bootstrap` for local setup only |
| Contracts | `schema(table)`, `validate_row`, `validate_rows`, `spark_schema`, `spark_rows` |
| Lake I/O | `initialize_lake` (validates existing columns and partition specs), `read_table(..., snapshot_id=...)`, `append_rows`, `current_snapshot_id` |
| Run logging | `with log_run(spark, config, run_id, stage, input_snapshot_id=..., matcher=...) as metrics:`; `matcher` required for match events, omitted otherwise; set observed row counts |
| Watermarks | `replay_window(watermark, upper, lookback_seconds)`: validation only, not ingestion |

`replace_fixture_table` is local test setup and rejects append-only tables.
Row-list validators target fixture-sized data. Distributed production validation
belongs to stage owners. Current downstream validation policies remain provisional
where the PLAN leaves them unspecified. See ASSUMPTIONS for approval ownership
and limits on watermarks, retries, snapshots and cross-system transactions.

## Independent fixture use

Use the [fixture setup in README](../README.md#load-fixtures-and-verify-everything)
for `fixture-v1`. Member 2 uses the raw or feature tables. Member 3 uses the
match and other lake tables. Use a separate database and warehouse when
fixture checks require exact counts.

For example, in a container-launched script:

```python
from common.config import load_config
from common.spark import create_spark
from common.tables import read_table

config = load_config("conf/local.yaml")
spark = create_spark(config, "Fixture exploration")
features = read_table(spark, config, "lake.candidate_features").where("run_id='fixture-v1'")
raw = read_table(spark, config, "lake.candidates")
metadata = features.join(raw, features.id == raw.candidate_id).select(
    features["*"], raw.experience_years, raw.is_deleted
)
```

This illustrates the proposed table-based metadata interface. For actual runs,
confirm snapshot/lineage conventions with affected owners and pass recorded
snapshot IDs. Never import another stage's implementation. Fixture bootstrap
writes precomputed serving rows directly; Member 3 still owns real staging/swap,
retry verification and publication recovery. Do not infer findings from fixtures.

## Dataproc and Supabase

Use the [standalone Dataproc runbook](dataproc.md) for the approved
PostgreSQL-on-master source and serving database, HDFS warehouse, and shared
YARN deployment. Its code bundle and launcher are used for both the current
JVM-backed stages and the distributed Python/model profile when ready.
`scripts/dataproc_preflight.py` remains a read-only diagnostic for a new
cluster environment. Supabase is the optional small hosted demo and uses the
same source stage with an approved session-pooler connection.

## Parallel PostgreSQL reads

Set `postgres.<role>.jdbc.fetchsize` and `postgres.<role>.jdbc.num_partitions`
in a profile. The base profile exposes
`PRISMALAKE_SOURCE_JDBC_FETCHSIZE`, `PRISMALAKE_SOURCE_JDBC_PARTITIONS`,
`PRISMALAKE_SERVING_JDBC_FETCHSIZE`, and `PRISMALAKE_SERVING_JDBC_PARTITIONS`.
Each role defaults to a fetch size of 1,000 and one JDBC partition.

Call `read_table(spark, config, logical, jdbc_partition_column="candidate_id")`
to opt into disjoint PostgreSQL hash predicates. Ingestion uses the frozen
source ID column, so rows can distribute even when all timestamps are equal.
Other callers retain a single read unless they provide a column. The helper
accepts a column identifier and generates the predicates internally. Connection
options come from the configured role. Parallel reads use separate PostgreSQL
connections and may increase database scan work. Tune the connection count and
measure full-load and incremental behavior on the target database.

## Djinni source preparation

The PLAN uses the English `train` releases. The pinned candidate shard contains
210,250 rows and the pinned job shard contains 141,897. The larger figures in the
PLAN describe the source corpus. The benchmark should report the counts actually
loaded. [Candidate release](https://huggingface.co/datasets/lang-uk/recruitment-dataset-candidate-profiles-english/tree/86255174c6c378a2b52cd7e81d79002c64d899a6) ·
[Job release](https://huggingface.co/datasets/lang-uk/recruitment-dataset-job-descriptions-english/tree/b56a6054c10f1266a141e37c8df66c79ff2863af)

| Frozen field | Mapping |
| --- | --- |
| `candidate_id`, `job_id` | Preserve each release's published `id`. |
| `title` | Preserve `Position`. Missing or blank candidate titles become SQL NULL. Jobs require a nonblank title. |
| `resume_text` | Preserve the publisher's concatenated `CV`, including whitespace and line breaks. |
| `description` | Preserve `Long Description` as published. |
| `skills_text`, `required_skills_text` | SQL NULL. The releases have no standalone skills fields. The published text stays available to the feature stage. |
| `experience_years` | Copy the nullable `Experience Years` double. Reject negative or nonfinite values. |
| `experience_required` | Map the published `Exp Years` labels `no_exp`, `1y`, `2y`, `3y`, `5y` to 0, 1, 2, 3, 5. Missing or unknown labels become SQL NULL. Unknown labels are counted. |
| `category` | Copy `Primary Keyword` as the publisher's category label. Empty optional strings become SQL NULL. |
| Candidate `english_level` | Copy the optional `English Level` label verbatim. |
| `updated_at`, `is_deleted` | Use the explicit UTC preparation timestamp and `false` as baseline ingestion metadata. The releases have no source change log or deletion status. Job `Published` is a publication date. |

Null required text, missing IDs or job titles, and embedded NULs in mapped text
are rejected. Empty CVs or descriptions are preserved where the frozen contract
allows them. The candidate component text columns are represented through the
published CV. The job company, job English level, publication date, language
tags, and exported indexes have no destination in the source tables.
[Candidate dataset card](https://huggingface.co/datasets/lang-uk/recruitment-dataset-candidate-profiles-english) ·
[Job label statistics](https://datasets-server.huggingface.co/statistics?dataset=lang-uk%2Frecruitment-dataset-job-descriptions-english&config=default&split=train)

Same-ID rows with identical mapped values collapse to one row. All occurrences
of an ID with conflicting mapped values are rejected. Different IDs are kept
even when their text overlaps. Sample and full runs use the same bounded Parquet
batches and disk-backed SQLite staging. Sample mode draws up to N physical rows
per source uniformly without replacement across all supplied shards before
validation. Use the same seed, shard order, and input files to reproduce the
selection. CSV rows are emitted in input order. The report records the method
and seed. Missing, duplicate and conflicting-row counts cover the selected
input rows, so the final count can be less than N.

### Download and prepare

From the repository root with the pinned Spark runtime image built:

```sh
mkdir -p artifacts/djinni
test -e artifacts/djinni/candidates.parquet || (
  curl -fL https://huggingface.co/datasets/lang-uk/recruitment-dataset-candidate-profiles-english/resolve/86255174c6c378a2b52cd7e81d79002c64d899a6/data/train-00000-of-00001.parquet -o artifacts/djinni/candidates.parquet.partial &&
  mv artifacts/djinni/candidates.parquet.partial artifacts/djinni/candidates.parquet
)
test -e artifacts/djinni/jobs.parquet || (
  curl -fL https://huggingface.co/datasets/lang-uk/recruitment-dataset-job-descriptions-english/resolve/b56a6054c10f1266a141e37c8df66c79ff2863af/data/train-00000-of-00001.parquet -o artifacts/djinni/jobs.parquet.partial &&
  mv artifacts/djinni/jobs.parquet.partial artifacts/djinni/jobs.parquet
)

test -d artifacts/djinni/sample-200-seed42 || docker run --rm --network none -v "$PWD:/workspace:ro" \
  -v "$PWD/artifacts/djinni:/djinni" -w /workspace \
  --entrypoint pl-python prismalake-runtime:0.2.0 -m scripts.prepare_djinni \
  --candidates /djinni/candidates.parquet --jobs /djinni/jobs.parquet \
  --updated-at 2026-11-27T00:00:00Z --sample 200 --seed 42 --output /djinni/sample-200-seed42
```

For the full release, replace the sample arguments with
`--full --output /djinni/full`. Preserve existing full-release files and use a
new output path when changing preparation settings. Use a timestamp at or before the first planned
ingestion cutoff. Each run writes two PostgreSQL-compatible CSVs and a
`report.json` with the input schemas, row counts and SHA-256 hashes, scanned
counts, missing values in mapped input fields, output null and blank counts,
rejection reasons, conflicts, dropped duplicates, and final counts. Output
and source files under `artifacts/` are ignored by Git. Keep sufficient disk
space for source files, temporary SQLite staging, and exported CSVs.

### Load and validate the PostgreSQL baseline

Run the same loader for either report mode. It uses the configured source table
names and copies bounded batches into a temporary staging table. Both target
tables commit together. A rerun skips rows that exactly match the prepared
baseline. A conflicting row, bad CSV header, duplicate ID, bad baseline
timestamp, or count mismatch aborts both tables. Unrelated IDs are preserved.
Validation compares every prepared row with PostgreSQL and makes no source
changes. Use a dedicated PostgreSQL source and fresh warehouse for each
benchmark baseline, because the ingest CLI reads every eligible source row.

Use `--batch-size` to tune the number of CSV records per COPY. The loader uses
local bootstrap credentials for setup, or the separately authorized remote
`--loader-user` with a hidden password prompt. Ingestion uses the source reader.
This is a baseline loader. If you append a different baseline after a warehouse
has advanced its watermark, rebuild the ingest baseline in a fresh warehouse.

## Canonical local Djinni run

From the repository root, start the `prismalake` project using [README](../README.md#clone-configure-and-start)
and prepare the 200-row-per-entity seed-42 sample above if it is absent.
The existing sample is in database `prismalake_djinni_dev` on the team's
PostgreSQL service. The separate `prismalake` database holds the onboarding fixtures.
Create the sample database only on a fresh machine where it does not exist:

```sh
docker compose -p prismalake exec -T postgres bash -s -- --database-only prismalake_djinni_dev \
  < infrastructure/init-postgres.sh
```

Define this shell function before running or inspecting the real-data profile:

```sh
pl_djinni() {
  docker compose -p prismalake exec -T \
    -e PRISMALAKE_LOCAL_POSTGRES_DATABASE=prismalake_djinni_dev \
    -e PRISMALAKE_LOCAL_WAREHOUSE=file:///warehouse/djinni-dev/source \
    -e PRISMALAKE_LOCAL_WAREHOUSE_1X=file:///warehouse/djinni-dev/scale-1x \
    -e PRISMALAKE_LOCAL_WAREHOUSE_10X=file:///warehouse/djinni-dev/scale-10x \
    -e PRISMALAKE_LOCAL_WAREHOUSE_100X=file:///warehouse/djinni-dev/scale-100x spark "$@"
}
pl_djinni pl-python -m scripts.load_djinni --config conf/local.yaml \
  load --mode sample --input artifacts/djinni/sample-200-seed42
pl_djinni pl-python -m scripts.load_djinni --config conf/local.yaml \
  validate --mode sample --input artifacts/djinni/sample-200-seed42
pl_djinni pl-python -m scripts.run_pipeline --config conf/local.yaml \
  --stage ingest --run-id local-djinni-200-seed42
for factor in 1 10 100; do
  pl_djinni pl-python -m scripts.run_pipeline --utility scale \
    --config "conf/local_scale_${factor}x.yaml" --run-id "local-djinni-200-seed42-scale-${factor}x"
done
```

Run the load, ingest and scale commands on a fresh setup. For a retry retain the
original run ID, warehouse and input snapshots. If the source has advanced, pin
the scale inputs to the snapshots from the original generation before retrying.

Inspect the persisted results without launching stages:

```sh
docker compose -p prismalake exec -T postgres psql -X -U postgres -d prismalake_djinni_dev <<'SQL'
\d app.candidates
\d app.jobs
SELECT 'candidates' AS entity, count(*) FROM app.candidates
UNION ALL SELECT 'jobs', count(*) FROM app.jobs;
SELECT candidate_id, category, updated_at, is_deleted FROM app.candidates ORDER BY candidate_id LIMIT 5;
SELECT job_id, category, updated_at, is_deleted FROM app.jobs ORDER BY job_id LIMIT 5;
SQL
pl_djinni pl-python -m scripts.run_pipeline --config conf/local.yaml \
  --utility inspect-lake --run-id inspect-source
for factor in 1 10 100; do
  pl_djinni pl-python -m scripts.run_pipeline --config "conf/local_scale_${factor}x.yaml" \
    --utility inspect-lake --run-id "inspect-scale-${factor}x"
done
docker compose -p prismalake exec -T airflow-scheduler airflow dags list-import-errors
docker compose -p prismalake exec -T postgres psql -X -U postgres -d airflow \
  -c "SELECT dag_id, run_id, state FROM dag_run WHERE dag_id = 'prismalake_pipeline' ORDER BY id DESC;"
```

Expected Spark counts are 200/200 for the source and isolated 1x, 2,000/2,000
for 10x, and 20,000/20,000 for 100x. The inspection prints raw snapshot IDs,
watermarks and up to ten ingestion attempts. The derived profiles have no
ingestion attempts or watermarks. Open [Airflow](http://127.0.0.1:8080), select
`prismalake_pipeline`, then select a run and its task logs when runs exist.
Keep the DAG paused until the teammate stage CLIs are available.

### Full-release storage and source choice

A local PostgreSQL 16 load of 210,250 candidates and 141,897 jobs measured
544,096,256 bytes for both source relations including indexes and TOAST.
The database grew from 8,065,507 to 552,210,915 bytes. The load generated
approximately 563,776,800 bytes of WAL, measured by LSN difference. Generated
WAL is distinct from retained disk usage. Supabase's Free allowance is 500 MB
of database size and its separate fixed disk is 2 GB. The measured relations
alone exceed the Free allowance. [Supabase database and disk sizes](https://supabase.com/docs/guides/platform/database-size)

The live project's allowance and current disk headroom could not be confirmed.
On a verified connection, run the command below for current database and
relation sizes. Compare the database size plus the local measured baseline
with the dashboard allowance, and leave disk headroom for WAL, batch staging
and existing project activity. Use a reviewed Supabase demo subset. For the
full Dataproc run, use the PLAN's PostgreSQL-on-master fallback after the
university approves that instance and its disk and network settings. The
same JDBC ingestion stage reads either source.

```sh
"$PYSPARK_DRIVER_PYTHON" -m scripts.load_djinni \
  --config conf/dataproc-ingest.yaml capacity
```

### Preview any Supabase smoke cleanup

After following the Dataproc launcher setup with the approved Supabase
session-pooler endpoint and exporting its reader password, run:

```sh
"$PYSPARK_DRIVER_PYTHON" -m scripts.load_djinni \
  --config conf/dataproc-ingest.yaml smoke-preview
```

The preview identifies complete known smoke cohorts by exact payload, IDs and
baseline timestamp, or by both changes and their shared timestamp for the
smoke delta. It supports the current 2/1 cohort and the prior 4/3 cohort. It
preserves unrelated IDs and rejects partial or changed cohorts. Use the
authorized `--loader-user` for preview if the source reader cannot inspect all
rows.

Review the target and returned IDs. **Only after explicit confirmation** run
the following with the displayed token and authorized loader login. The
transaction locks the two source tables, rechecks the payload and token,
and deletes only the confirmed keys. A mismatch or detected delete side
effect causes rollback.

```sh
"$PYSPARK_DRIVER_PYTHON" -m scripts.load_djinni \
  --config conf/dataproc-ingest.yaml --loader-user "$DJINNI_LOADER_USER" \
  smoke-delete --confirm-token "$CONFIRMED_SMOKE_TOKEN"
```

The full load, verification and serving setup use the
[standalone Dataproc runbook](dataproc.md).

## Generate isolated Iceberg scale inputs

Use `conf/dataproc.yaml` for the original 1x PostgreSQL ingestion. The generator
reads the resulting raw Iceberg tables and writes a new warehouse. The derived
1x profile makes an exact copy when an isolated baseline is useful. The 10x and
100x profiles repeat every candidate and job 10 or 100 times. The synthetic IDs
encode scale, entity, replica ordinal and original ID. The generator preserves
the raw text, timestamps, categories, nullable fields and tombstones, so their
joint distributions stay exact. Synthetic rows receive the generation run ID.
Identical text across replicas is expected and does not represent additional
independent source observations.

The profiles are standalone, so use the same `--config` value for generation
and downstream stages that consume that scale. Set the original 1x warehouse
and a separate destination root for each scale. The baseline and every configured
1x, 10x and 100x destination are checked for pairwise overlap, including nested
paths. Before running any Dataproc scale profile, set all three destinations
with `DATAPROC_ICEBERG_WAREHOUSE_1X`, `DATAPROC_ICEBERG_WAREHOUSE_10X`, and
`DATAPROC_ICEBERG_WAREHOUSE_100X`. Use HDFS paths under the authorized project
root and the existing cluster jar settings.
The generator requires no database credentials. Downstream stages that use
PostgreSQL still need their configured roles.

Use the [Dataproc scale commands](dataproc.md#3-run-the-currently-implemented-stages-after-approval)
for HDFS runs.

For local tests, set `PRISMALAKE_LOCAL_WAREHOUSE` to the source URI if it differs
from `file:///warehouse/local/source`. The local scale profiles default to separate paths
under the Spark container's `/tmp`. Override them with
`PRISMALAKE_LOCAL_WAREHOUSE_1X`, `PRISMALAKE_LOCAL_WAREHOUSE_10X` and
`PRISMALAKE_LOCAL_WAREHOUSE_100X` as needed.

See the [canonical local commands](#canonical-local-djinni-run) for generation.

Generation pins both raw snapshots at start. To reproduce a run after the 1x
tables have advanced, set `inputs.snapshots.lake.candidates` and
`inputs.snapshots.lake.jobs` in an extending YAML profile. Under
`inputs.snapshots`, use the literal keys `lake.candidates` and `lake.jobs`
with their integer snapshot IDs. Keep one writer per destination and wait for
both raw tables before starting downstream. Each table commits independently.
A retry with the same run ID and source snapshots reuses completed commits and
writes any missing table. A destination with different committed raw data is
rejected. Iceberg snapshot summaries and the generator's JSON report record
the source snapshot IDs, scale, run ID and counts. The generator performs no
PostgreSQL ingest, so it leaves ingestion watermarks empty and emits no ingest
manifest event.

## Run the pipeline

The shared runner submits ingest, features, match and publish in order.
It passes one YAML profile and one logical run ID to each stage. Derived Iceberg
scale profiles start at features. The runner checks all selected entry points
before the first submission. Stages own their outputs and manifest records.
A nonzero stage exit blocks subsequent stages.

### Run standalone ingest on a clean clone

After [initial startup](../README.md#clone-configure-and-start), seed only the
source fixtures in the fresh project. Run from the repository root:

```sh
docker compose -p prismalake exec -T spark pl-python - <<'PY'
from common.config import load_config
from scripts.load_fixtures import seed_postgres
from scripts.validate_fixtures import validate_fixtures

config = load_config('conf/local.yaml')
fixtures = validate_fixtures()
seed_postgres(config, {name: rows for name, rows in fixtures.items() if name.startswith('app.')})
PY
docker compose -p prismalake exec -T spark pl-python -m scripts.run_pipeline \
  --config conf/local.yaml --stage ingest --run-id clean-clone-ingest
docker compose -p prismalake exec -T spark pl-python -m scripts.run_pipeline \
  --config conf/local.yaml --stage ingest --run-id clean-clone-ingest
docker compose -p prismalake exec -T spark pl-python -m scripts.run_pipeline \
  --config conf/local.yaml --utility inspect-lake --run-id inspect-clean-clone
```

On a fresh project the lake has 200 candidates and 50 jobs, both watermarks,
and one successful ingest attempt for each invocation. The retry writes no
raw rows if PostgreSQL is unchanged. Keep the retry's logical run ID stable.

### Submit the stages

From a local Compose project with source data:

```sh
docker compose exec -T spark pl-python -m scripts.run_pipeline \
  --config conf/local.yaml --run-id djinni-local
```

Use `--stage ingest` to run only the implemented ingestion CLI. To retry one
failed stage after correcting the cause, select it with `--stage` and retain
the original run ID and config. The plain runner defaults to no automatic
retries. For a verified rerunnable stage, set `--retries 1` and optionally
`--retry-delay SECONDS`. Keep submissions for the same source and warehouse
serialized. The ingestion stage also holds its existing PostgreSQL advisory
lock across Airflow and manual submissions.

Use the [standalone Dataproc runbook](dataproc.md) for YARN client settings,
executor files and archives. Keep Airflow on the local development runtime
until standalone Dataproc execution succeeds. DAG parameters and XCom carry
the config path and run metadata.

```sh
docker compose exec -T airflow-scheduler airflow dags unpause prismalake_pipeline
docker compose exec -T airflow-scheduler airflow dags trigger prismalake_pipeline \
  --conf '{"config":"conf/local.yaml","pipeline_run_id":"djinni-local"}'
```

Set `PRISMALAKE_AIRFLOW_CONFIG` for the default profile and
`PRISMALAKE_AIRFLOW_SCHEDULE` to a cron expression when a schedule is approved.
The default is manual with catchup disabled. The DAG allows one active run at
a time and retries ingestion once after one minute using the same run ID.
Downstream tasks default to manual retry by task clearing while their
rerun contracts are being verified. A run ID is derived from the Airflow run
identity if omitted. Keep the profile and worker settings stable across retries.
Explicit Airflow backfills use separate DAG run identities. Ingestion still
uses the current source clock and replay window, so historical reconstruction
requires an appropriate source snapshot and warehouse.

The active DAG uses the four-stage CLI interface. Per-matcher task fan-out
requires Member 2's selector and concurrent slice validation. Wiring analysis
requires Member 3's CLI. CI runs the Airflow dependency and failure tests in
the Airflow runtime with submission doubles. These tests are separate from
the real ingestion and full-pipeline checks.

### Test Airflow with submission doubles

Use temporary SQLite metadata so the test runs stay out of the live Airflow UI:

```sh
docker compose -p prismalake exec -T airflow-scheduler sh -ec '
  scratch=$(mktemp -d /tmp/pl-airflow-tests.XXXXXX)
  printf "Airflow test files: %s\n" "$scratch"
  export AIRFLOW_HOME="$scratch"
  export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="sqlite:///$scratch/airflow.db"
  export AIRFLOW__CORE__EXECUTOR=SequentialExecutor
  export AIRFLOW__LOGGING__BASE_LOG_FOLDER="$scratch/logs"
  airflow db migrate
  python -m unittest discover -s orchestration/airflow/tests -v
'
```

## Benchmark runs and result files

Each benchmark writes versioned JSON with its dataset label, input kind,
environment, code and effective configuration fingerprints, status and individual
measurements. Keep current measurements under ignored `artifacts/benchmarks/`.
Keep superseded runs under `artifacts/benchmark-history/`. Readiness records
belong in a separate status file. Filter on `comparison_eligible` before
charting PLAN comparisons.

Both harnesses accept an `@path/to/case.args` file with one CLI token per line.
Keep the argument file, environment profile, and any input snapshot IDs or
file hashes together. Change those settings to switch dataset, scale, executor
count, or serving endpoint. Use a fresh run ID, warehouse for initial ingestion,
and output file for each repeat. `benchmark_pipeline --input-artifact` records
SHA-256 for preparation reports or other supplied input files. Verify the
PostgreSQL rows against the same prepared inputs before timing an ingest.

### B1 and B5 on PostgreSQL

B1 streams normalized candidate embeddings from JSONL with `id` and
`embedding` into a temporary table. Supply a JSON-array query embedding and
the embedding model/revision. Keep candidate-file order, the query, and
database settings fixed across sizes. Defaults are 1K, 10K, 100K and the
whole supplied candidate file, with the first N candidates used at each
finite size. A full real case requires `--expected-full-candidates` from its
reviewed embedding export. A count mismatch produces an insufficient-input
case without timing. There is no ANN index. The cosine-distance query fetches exact
top-50 with a stable ID tie break. JSON reports server planning/execution
time, actual result counts, buffer counters and sort memory/disk observations
from `EXPLAIN ANALYZE`. Sort space is scoped to the sort nodes. PostgreSQL
16's plan does not provide total peak backend memory. Cases with fewer than
the requested rows are reported separately.
[PostgreSQL EXPLAIN](https://www.postgresql.org/docs/16/using-explain.html)

For B1 real measurements configure `--vectors`, `--query-vector`,
`--embedding-model`, and the expected number of full candidate vectors.
Set `--data-kind real` for the full release export. Insert/load time and warmup
iterations are excluded from query timings. For B5 use a real published run visible through
`prismalake.latest_matches` and the appropriate profile. It measures
client-observed execute-plus-fetch time over an established connection and
one read-only repeatable-read snapshot. It records the visible run ID, one
entry per query and hit-only median and p95. Set
`--expected-published-run-id` to pin the intended run inside that snapshot.
Use repeated `--job-id` arguments for a controlled panel of jobs. B1 depends on
Member 2's real candidate and job query embeddings. B5 depends on a real
published match run from Member 3.

### B2 and B3 on Dataproc

Use the standard stage runner with separate destinations and fresh run
IDs. B2 compares the original 1x PostgreSQL ingestion profile with derived
10x and 100x Iceberg profiles. Scale generation is preparation. Derived
cases measure features, match and publish without an ingest attempt. B3 keeps
the same 10x baseline, pins inputs and requests 2, 4 and 8 workers in separate
runs with fixed allocation. Preserve the cfg/model revision and raw snapshot
IDs for each case. Keep serving targets and immutable output run IDs
distinct where the publication contract requires it.

```sh
"$PYSPARK_DRIVER_PYTHON" -m scripts.benchmark_pipeline --benchmark B2 \
  --config conf/dataproc.yaml --run-id b2-real-1x --dataset djinni-english \
  --data-kind real --output /tmp/b2-1x.json

export PRISMALAKE_FIXED_EXECUTORS=true
for count in 2 4 8; do
  DATAPROC_NUM_EXECUTORS="$count" "$PYSPARK_DRIVER_PYTHON" -m scripts.benchmark_pipeline \
    --benchmark B3 --config conf/scale_10x.yaml --run-id "b3-10x-$count" \
    --dataset djinni-10x --data-kind synthetic --output "/tmp/b3-10x-$count.json"
done
```

For the remaining B2 cases use `conf/scale_10x.yaml` and
`conf/scale_100x.yaml`, PLAN-specified derived inputs, and distinct run IDs. To export
an Airflow or previous run, use `--collect-only` and its original profile and
run ID. The exporter reads only that run's manifest rows. It records the
stage, matcher, counts, status, input snapshot ID, UTC epoch microseconds,
elapsed milliseconds and observed executors. A local `--stage ingest`
measurement is partial by design. Missing entry points produce a blocked
result. Failed, incomparable or incomplete attempts and observed B3 worker
mismatches are excluded from comparison eligibility.

The canonical local B2 check times initial ingest from the seeded real-data
sample into an isolated empty warehouse. Use the current run's arguments,
effective profile and ledger when reviewing its code fingerprint and timing:

```sh
cat artifacts/benchmark-status.json
cat artifacts/benchmark-config/b2-local-real-ingest.args
cat artifacts/benchmarks/b2-local-djinni-200-seed42.json
```

To repeat the case, copy the YAML and argument files within
`artifacts/benchmark-config/`. Set a fresh warehouse in the YAML and update the
profile path, run ID and output path in the arguments. Validate the prepared
CSV files against PostgreSQL before running the new case:

```sh
pl_djinni pl-python -m scripts.load_djinni --config conf/local.yaml \
  validate --mode sample --input artifacts/djinni/sample-200-seed42
docker compose -p prismalake exec -T spark pl-python -m scripts.benchmark_pipeline \
  @artifacts/benchmark-config/b2-local-real-ingest-repeat.args
```

This measures an ingestion stage at sample size. Dataproc scaling is pending.
Full B2 and B3 require the features, match and publish entry points. B4 remains
Member 2's LSH-versus-exact benchmark and requires matching outputs on the
same features and job panel.

The executor metric is the observed peak of simultaneously registered
non-driver workers during the stage attempt, before its manifest append.
It includes workers that deregistered before the attempt ended. Local Spark
reports one process. Fixed allocation sets Spark's executor instances and
disables dynamic allocation. B3 requires observed peaks to match the request.
New benchmark submissions label this measurement `peak_registered_workers`.
`--collect-only` exports unversioned history with an unknown measurement
convention and marks B3 comparison-ineligible. Keep the driver terminal
diagnostic if a stage has zero or unavailable telemetry or the ledger write
cannot be confirmed. YARN and full-stage measurements still require Dataproc
runs. [Spark status store](https://raw.githubusercontent.com/apache/spark/v3.5.3/core/src/main/scala/org/apache/spark/status/AppStatusStore.scala)


## Check an existing Iceberg warehouse

Startup checks the current column order, types, nullability, and partition
spec of each existing frozen table before creating missing ones. An
incompatible table raises `LakeLayoutError`
with the table and observed layout. The check preserves existing data and
snapshots. Use a new `PRISMALAKE_LOCAL_WAREHOUSE` or
`DATAPROC_ICEBERG_WAREHOUSE` to start with empty compatible tables.

For a reviewed in-place evolution from the pre-matcher foundation, first
record the current snapshot IDs and confirm the intended warehouse. The
following Spark SQL is for a manifest missing `matcher` and a matches table
with an unpartitioned current spec. Use the actual configured catalog and
table names, and apply only the statements for the mismatches detected.

```sql
ALTER TABLE prismalake.lake.run_manifest ADD COLUMNS (matcher STRING AFTER stage);
ALTER TABLE prismalake.lake.matches ADD PARTITION FIELD run_id;
ALTER TABLE prismalake.lake.matches ADD PARTITION FIELD matcher;
```

Partition evolution applies to new writes and preserves the older files and
snapshots. The added column is null on old manifest rows. If those rows
include match-stage events, keep that history out of matcher benchmarks unless
the original strategies can be established from trusted run evidence. No
migration runs automatically. [Iceberg DDL](https://iceberg.apache.org/docs/1.8.1/spark-ddl/)

## Team integration

1. In the integration checkout, refresh remote references and verify the
   frozen machine contracts before running the combined branch. Compare
   Member 2's changes from its merge base. That branch predates the freeze
   and a direct tree comparison includes reversals of later main changes.
   Bring in the feature changes against the current baseline and request
   an affected-owner review of shared interfaces:

   ```sh
   git fetch origin
   git diff --name-status origin/main...origin/codex/member-2-features
   git diff --exit-code 601ea43 -- contracts/schemas contracts/iceberg.sql contracts/postgres.sql data/fixtures
   docker compose -p prismalake exec -T spark pl-python -m scripts.pipeline_status --require-complete
   docker compose -p prismalake exec -T spark pl-python -m scripts.run_module_tests
   ```

2. Agree on match selector and tie rules, raw snapshot access, and serving
   lifecycle with Members 2 and 3. When the readiness check passes, use a
   fresh database and warehouse in the existing Compose project. Keep the
   scratch locations until test evidence is recorded and cleanup is approved:

   ```sh
   integration_id="team_integration_$(date -u +%Y%m%d%H%M%S)"
   docker compose -p prismalake exec -T postgres bash -s -- --database-only "$integration_id" \
     < infrastructure/init-postgres.sh
   docker compose -p prismalake exec -T \
     -e PRISMALAKE_LOCAL_POSTGRES_DATABASE="$integration_id" \
     -e PRISMALAKE_LOCAL_WAREHOUSE="file:///tmp/$integration_id/warehouse" spark \
     pl-python -m scripts.run_fixture_pipeline --config conf/local.yaml --run-id "$integration_id"
   ```

3. Follow the [Dataproc commands](dataproc.md) for PostgreSQL/HDFS capacity,
   executor connectivity, and the isolated standalone ingest. Then verify the
   Python/model profile and publication, capture the PLAN benchmark cases, and
   enable Airflow submissions only after the standalone path passes.
