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
| Lake I/O | `initialize_lake`, `read_table(..., snapshot_id=...)`, `append_rows`, `current_snapshot_id` |
| Run logging | `with log_run(spark, config, run_id, stage, input_snapshot_id=..., matcher=...) as metrics:`; `matcher` required for match events, omitted otherwise; set observed row counts |
| Watermarks | `replay_window(watermark, upper, lookback_seconds)`: validation only, not ingestion |

`replace_fixture_table` is local test setup and rejects append-only tables.
Row-list validators target fixture-sized data; distributed production validation
belongs to stage owners. Current downstream validation policies remain provisional
where the PLAN leaves them unspecified. See ASSUMPTIONS for approval ownership
and limits on watermarks, retries, snapshots and cross-system transactions.

## Independent fixture use

README loads 200 candidates, 50 jobs, raw/feature/match examples and serving rows
under `fixture-v1`. Member 2 consumes raw tables for features or feature tables
for matching; Member 3 consumes matches/other lake tables for publishing/analysis.
One-hot embeddings and fixed scores are mocks, not actual model results. The
example manifest row is validated but not loaded as a measurement.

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

Fixture-loader `--target postgres` includes source **and serving** examples;
`--target lake` replaces only lake fixture tables. Both require the explicit local
confirmation flag shown in README. Reloading preserves unrelated PostgreSQL rows,
so use isolated disposable volumes for exact-count verification. Do not overwrite
valuable member outputs to repeat onboarding.

## CI integration

README describes executable checks. Available module tests belong in each
stage's `tests/` and CI discovers them as they are added. Once all four real
`run.py` entry points exist, `scripts/run_fixture_pipeline.py` runs the real CLIs
on an isolated clean lake, seeded with source data only. It validates output
contracts, successful manifest events, deletion exclusion and served LSH equality.
Missing implementations are reported as NOT RUN; strict availability mode fails.
This is not replaced with passing stubs. Add algorithm/retry/publication-atomicity
checks with the actual member-owned implementations.

## Dataproc and Supabase

No university/provider deployment settings are assumed. Run the standard-library
preflight on an existing authorized cluster:

```sh
python3 scripts/dataproc_preflight.py
```

Optionally inspect existing resources after setting these variables to verified
values (not placeholders or invented addresses):

```sh
python3 scripts/dataproc_preflight.py \
  --warehouse "$DATAPROC_ICEBERG_WAREHOUSE" \
  --iceberg-jar "$DATAPROC_ICEBERG_JAR" \
  --postgres-jar "$DATAPROC_POSTGRES_JAR" \
  --model-path "$PRISMALAKE_MODEL_PATH" \
  --postgres-host "$REMOTE_POSTGRES_HOST" \
  --postgres-port "$REMOTE_POSTGRES_PORT"
```

The script inspects versions, HDFS defaults/read/write permission predicates/ACLs,
existing jars, package/model presence and optional TCP reachability. It does not
install, upload, provision, change permissions, test HDFS writes or authenticate
to PostgreSQL. Failures exit nonzero; absent optional inputs say UNVERIFIED.

Member 1 verifies Spark **and Scala**, Python/Java/Hadoop, compatible Iceberg/JDBC
jars, HDFS behavior/permissions and network/TLS/role requirements. Member 2 verifies
executor package/model revision/distribution and offline access; Member 3 verifies
serving/analysis dependencies. Check Supabase capacity and document any demo subset.
The PLAN's cluster-matching requirement remains unverified until actual inspection.

Populate `DATAPROC_*` and `REMOTE_*` using verified values, then inject them through
the process environment. `conf/dataproc.yaml` requires HDFS warehouse/jar paths
and an executor count, leaving the Spark master to `spark-submit`. Ensure `common/`
is importable on the driver and packages/models reach every executor; submission
and distribution choices await preflight. Use the PLAN's conditional fallbacks
only when needed and authorized.

`conf/supabase.yaml` uses hosted PostgreSQL with local compute. Dataproc plus
Supabase keeps `conf/dataproc.yaml` and the remote database values. Local fixture
tools refuse remote profiles. These configuration interfaces are ready, but
actual NYU/Supabase access, execution and benchmark results remain unverified.
