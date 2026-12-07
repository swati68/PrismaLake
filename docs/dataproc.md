# Standalone Dataproc deployment

Use the approved PostgreSQL instance on the Dataproc master for the full
English Djinni source and serving tables. It must be approved for application
data, reachable from YARN executors, and configured for TLS. Ask the cluster
operator for a dedicated database, a read-only source login, an authorized
loader, and a serving writer scoped to `prismalake`. If the master instance
is unavailable, ask for an approved reachable PostgreSQL endpoint and keep
the same profiles. The PLAN also allows staging data in HDFS, which would
need a separately reviewed source handoff and an approved serving endpoint.
Supabase remains available for an approved small demo.

Reuse the manually verified Spark 3.5.3, Scala 2.12.18, Java 11, Python
3.11.14, Iceberg 1.8.1, and PostgreSQL JDBC 42.7.8. HDFS-backed Iceberg and
Supabase pooler JDBC were verified separately. Executor access to the master
database, YARN telemetry, and the distributed model environment remain to be checked.

## 1. Check the target from browser SSH

Run on the approved Dataproc master. Use the database DNS name covered by
its TLS certificate. A loopback-only listener cannot serve executor nodes.
Connecting locally as the source reader does not establish executor access.

```bash
hostname -f
command -v psql pg_isready
yarn node -list
read -r -p 'Approved PostgreSQL DNS name: ' REMOTE_POSTGRES_HOST
read -r -p 'Approved database name: ' REMOTE_POSTGRES_DATABASE
read -r -p 'Source reader login: ' REMOTE_POSTGRES_READ_USER
read -r -p 'Serving writer login: ' REMOTE_POSTGRES_WRITE_USER
read -r -p 'Trusted CA PEM absolute path: ' PRISMALAKE_CA
export REMOTE_POSTGRES_HOST REMOTE_POSTGRES_DATABASE REMOTE_POSTGRES_READ_USER REMOTE_POSTGRES_WRITE_USER
export REMOTE_POSTGRES_PORT="${REMOTE_POSTGRES_PORT:-5432}"
export PGHOST="$REMOTE_POSTGRES_HOST" PGPORT="$REMOTE_POSTGRES_PORT"
export PGDATABASE="$REMOTE_POSTGRES_DATABASE" PGSSLMODE=verify-full PGSSLROOTCERT="$PRISMALAKE_CA"
pg_isready -t 5

psql -X -W -v ON_ERROR_STOP=1 -U "$REMOTE_POSTGRES_READ_USER" <<'SQL'
BEGIN READ ONLY;
SELECT current_database(), current_user, inet_server_addr(),
       (SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()) AS tls;
SELECT to_regclass('app.candidates') AS candidates,
       to_regclass('app.jobs') AS jobs,
       has_schema_privilege(to_regnamespace('app'), 'USAGE') AS app_usage,
       has_table_privilege(to_regclass('app.candidates'), 'SELECT') AS candidate_select,
       has_table_privilege(to_regclass('app.jobs'), 'SELECT') AS job_select;
SELECT has_table_privilege(to_regclass('app.candidates'), 'INSERT,UPDATE,DELETE,TRUNCATE')
          OR has_table_privilege(to_regclass('app.jobs'), 'INSERT,UPDATE,DELETE,TRUNCATE')
          AS source_writer_privilege;
SELECT has_function_privilege('pg_try_advisory_lock(bigint)', 'EXECUTE') AS can_lock;
SELECT pg_size_pretty(pg_database_size(current_database())) AS database_size;
ROLLBACK;
SQL

psql -X -W -v ON_ERROR_STOP=1 -U "$REMOTE_POSTGRES_WRITE_USER" <<'SQL'
BEGIN READ ONLY;
SELECT current_user,
       has_schema_privilege(to_regnamespace('prismalake'), 'USAGE') AS serving_usage,
       has_schema_privilege(to_regnamespace('prismalake'), 'CREATE') AS serving_staging,
       has_table_privilege(to_regclass('prismalake.matches'), 'SELECT') AS match_select,
       has_table_privilege(to_regclass('prismalake.matches'), 'INSERT') AS match_insert,
       has_table_privilege(to_regclass('prismalake.published_runs'), 'INSERT') AS ledger_insert;
ROLLBACK;
SQL

df -h "$HOME"
hdfs_ns=$(hdfs getconf -confKey fs.defaultFS)
export PRISMALAKE_HDFS_HOME="${hdfs_ns%/}/user/ss20478_nyu_edu"
hdfs dfs -df -h "$PRISMALAKE_HDFS_HOME"
hdfs dfs -count -q -h -v "$PRISMALAKE_HDFS_HOME"
hdfs dfs -getfacl "$PRISMALAKE_HDFS_HOME"
hdfs dfs -test -r "$PRISMALAKE_HDFS_HOME" && hdfs dfs -test -w "$PRISMALAKE_HDFS_HOME"
```

Missing tables may mean the approved empty database has yet to be initialized.
The operator should also check the mounts holding the actual PostgreSQL data
and WAL. With an account allowed to inspect `data_directory` on that master:

```bash
read -r -p 'Authorized PostgreSQL operator login: ' PG_OPERATOR
pg_data_dir=$(psql -XAt -W -v ON_ERROR_STOP=1 -U "$PG_OPERATOR" -c 'SHOW data_directory')
test -n "$pg_data_dir" && df -h "$pg_data_dir" "$pg_data_dir/pg_wal"
```

The local full-source reference is about 552 MB of database data and 587 MB of
WAL files. Allow capacity for staging, WAL, serving outputs, and concurrent
jobs. HDFS needs room for separate ingestion and scale roots, replicated
Iceberg data and metadata, model and environment archives, and YARN staging.
Check effective parent quotas with the cluster operator if quota is inherited.
Check directory traversal in the ACL as well. These commands only inspect state.
[Hadoop filesystem checks](https://hadoop.apache.org/docs/r3.3.6/hadoop-project-dist/hadoop-common/FileSystemShell.html)

## 2. Prepare the unified launcher

Build the code bundle locally from the current working tree, then transfer it
using the university's approved browser SSH upload workflow. Use a fresh
filename when rebuilding after the missing teammate entry points land. The
archive excludes credentials, models, datasets, and generated results.

```sh
bundle_dir=$(mktemp -d "${TMPDIR:-/tmp}/prismalake-bundle.XXXXXX")
python3 scripts/package_dataproc.py "$bundle_dir/prismalake-dataproc.tar.gz"
shasum -a 256 "$bundle_dir/prismalake-dataproc.tar.gz"
```

On the master, verify the checksum against the local one and extract into a
private directory:

```bash
sha256sum "$HOME/prismalake-dataproc.tar.gz"
umask 077
deploy_root=$(mktemp -d "$HOME/prismalake-deploy.XXXXXXXX") &&
  tar -xzf "$HOME/prismalake-dataproc.tar.gz" -C "$deploy_root" &&
  cd "$deploy_root/prismalake-dataproc"
```

Place the trusted CA at
`prismalake-postgres-ca.pem` in the extracted root. The driver uses that
basename and Spark localizes the same file to executors. Use the existing
driver Python if it imports `yaml`, `psycopg`, and `jsonschema`. If it needs
these packages, use the archived hash-pinned driver requirements with an
approved Python 3.11 environment and wheelhouse:

```bash
python3 -m venv "$PWD/.driver-venv"
export PYSPARK_DRIVER_PYTHON="$PWD/.driver-venv/bin/python"
"$PYSPARK_DRIVER_PYTHON" -m pip install --no-index --find-links "$APPROVED_WHEELHOUSE" \
  --only-binary=:all: --require-hashes --no-deps -r requirements-dataproc-driver.txt
```

From the extracted root, with unused isolated HDFS roots for a new run:

```bash
source scripts/dataproc-env.sh
test -r "$PWD/prismalake-postgres-ca.pem"
export REMOTE_POSTGRES_SSLMODE=verify-full
export REMOTE_POSTGRES_SSLROOTCERT=prismalake-postgres-ca.pem
export PRISMALAKE_SPARK_FILES="$PWD/prismalake-postgres-ca.pem"
export REMOTE_POSTGRES_JDBC_URL="jdbc:postgresql://$REMOTE_POSTGRES_HOST:$REMOTE_POSTGRES_PORT/$REMOTE_POSTGRES_DATABASE"
export DATAPROC_NUM_EXECUTORS=2
export PRISMALAKE_FIXED_EXECUTORS=true
export DATAPROC_ICEBERG_WAREHOUSE="$PRISMALAKE_HDFS_HOME/prismalake-full-source"
export DATAPROC_ICEBERG_WAREHOUSE_1X="$PRISMALAKE_HDFS_HOME/prismalake-derived-1x"
export DATAPROC_ICEBERG_WAREHOUSE_10X="$PRISMALAKE_HDFS_HOME/prismalake-derived-10x"
export DATAPROC_ICEBERG_WAREHOUSE_100X="$PRISMALAKE_HDFS_HOME/prismalake-derived-100x"
set +x
read -r -s -p 'Source reader password: ' REMOTE_POSTGRES_READ_PASSWORD
printf '\n'
export REMOTE_POSTGRES_READ_PASSWORD

"$PYSPARK_DRIVER_PYTHON" -m scripts.run_pipeline --config conf/dataproc-ingest.yaml \
  --run-id postgres-jdbc-check --utility jdbc
"$PYSPARK_DRIVER_PYTHON" -m scripts.run_pipeline --config conf/dataproc-ingest.yaml \
  --run-id yarn-executors-check --utility executors
```

The helper searches existing Spark, Ivy, and Maven caches for the verified
jars. The JDBC probe issues a read-only query through four Spark task
partitions and reports connection addresses and TLS. It exercises scheduling
placements for this submission. Check additional worker subnets with the
operator if the placement does not cover them. YARN submission uses its normal
temporary staging even for the read-only probe. To probe the serving login,
read and export `REMOTE_POSTGRES_WRITE_PASSWORD` using the same hidden prompt,
then use `--config conf/dataproc.yaml --utility jdbc --role serving`.
The executor probe runs a small Spark job, prints the YARN application ID and
the observed peak of simultaneously registered non-driver executors, and
fails if the fixed worker request is unmet. It writes no lake data. Save the
probe output with the YARN application ID. For B3 repeat with 2, 4 and 8 and
retain the observed count on each actual stage manifest as well.

## 3. Run the currently implemented stages after approval

Only proceed with an approved database and HDFS destinations. If the
operator provisioned an empty database, initialize it with the frozen
`contracts/postgres.sql` and have the operator grant scoped roles. Reusing
the same approved database for source and serving retains `app` and
`prismalake` as separate schemas. The loader needs temporary-table creation,
source SELECT/INSERT and the locks used by the loader. The serving writer
needs grants appropriate for Member 3's transactional publication, including
staging and ledger insertion. Keep the source reader read-only. Confirm
`pgvector` availability separately for B1.

For an empty database approved for bootstrap, the database operator runs:

```bash
psql -X -W --single-transaction -v ON_ERROR_STOP=1 -U "$PG_OPERATOR" -f contracts/postgres.sql
```

Set `DJINNI_INPUT` to the approved private directory containing the prepared
full CSVs and their report. Check free space and confirm the intended
database and HDFS locations before running the writes below:

```bash
read -r -p 'Authorized loader login: ' DJINNI_LOADER_USER
read -r -p 'Prepared full CSV/report directory: ' DJINNI_INPUT
test -r "$DJINNI_INPUT/report.json"
"$PYSPARK_DRIVER_PYTHON" -m scripts.load_djinni --config conf/dataproc-ingest.yaml \
  --loader-user "$DJINNI_LOADER_USER" load --mode full --input "$DJINNI_INPUT" &&
"$PYSPARK_DRIVER_PYTHON" -m scripts.run_pipeline --config conf/dataproc-ingest.yaml \
  --stage ingest --run-id full-djinni-1x
```

For a separate source comparison run `validate` in place of `load`.
The saved full-release report contains 210,250 candidates and 141,897 jobs.
Use the actual loader totals and compatible manifest counts to verify the run.
For a bounded first run, select the approved prepared sample, `--mode sample`,
and distinct database, run ID and HDFS destinations.
Check the latest Iceberg counts, snapshots, watermarks and ingest manifest:

```bash
"$PYSPARK_DRIVER_PYTHON" -m scripts.run_pipeline --config conf/dataproc-ingest.yaml \
  --run-id full-djinni-1x --utility inspect-lake
```

When space and permissions are confirmed, derive isolated
raw inputs from a fixed source snapshot pair. Set the pair in
`inputs.snapshots` in the scale profiles when reproducing a run.

```bash
for factor in 1 10 100; do
  "$PYSPARK_DRIVER_PYTHON" -m scripts.run_pipeline --config "conf/scale_${factor}x.yaml" \
    --run-id "full-djinni-scale-${factor}x" --utility scale || break
done
```

The hosted-demo smoke verifier and generated source-only SQL remain available
in the same archive for an explicitly approved empty demo database. They use
the same launcher and ingestion stage. The synthetic fixture probe expects
3 initial writes, 2 delta writes and 0 on retry.

## 4. Add distributed Python when Member 2's bundle is ready

Use the same YARN client launcher and stage commands. The current ingestion
and scale stages execute their data work through Spark SQL and JDBC. The
feature stage needs a Python runtime on driver and workers with Member 2's
pinned Python 3.11 environment, pandas, Arrow, ONNX Runtime, and tokenizers.
The deployment bundle includes the hashed compute dependency set. Use the Spark distribution's PySpark 3.5.3 libraries.
Pack dependencies on Linux for the cluster's architecture and compatible
system libraries. A `conda-pack` archive carries its own Python. Keep a
lock, archive checksum and the exact MiniLM revision. Do not package a macOS
environment or install dependencies inside tasks.

After administrator approval, place the code, environment and model archives
in an approved HDFS staging directory. The model archive should unpack with
`REVISION` and `tokenizer.json` at its root and `onnx/model.onnx` below it. Unpack the same model beside the extracted code
on the driver, under `minilm_model/`, and select the matching absolute driver
interpreter. Set the archive URIs to their approved values:

```bash
read -r -p 'Approved driver Python environment: ' APPROVED_DRIVER_ENV
read -r -p 'Approved code archive HDFS URI: ' CODE_ARCHIVE
read -r -p 'Approved Python archive HDFS URI: ' PYTHON_ARCHIVE
read -r -p 'Approved MiniLM archive HDFS URI: ' MODEL_ARCHIVE
hdfs dfs -test -r "$CODE_ARCHIVE" &&
  hdfs dfs -test -r "$PYTHON_ARCHIVE" &&
  hdfs dfs -test -r "$MODEL_ARCHIVE"
export PYSPARK_DRIVER_PYTHON="$APPROVED_DRIVER_ENV/bin/python"
source scripts/dataproc-env.sh
export PRISMALAKE_SPARK_ARCHIVES="$CODE_ARCHIVE#prismalake_code,$PYTHON_ARCHIVE#python_env,$MODEL_ARCHIVE#minilm_model"
export PRISMALAKE_EXECUTOR_PYTHONPATH="./prismalake_code/prismalake-dataproc"
export PYSPARK_PYTHON=./python_env/bin/python
export PRISMALAKE_MODEL_PATH="$PWD/minilm_model"
export PRISMALAKE_EXECUTOR_MODEL_PATH=./minilm_model
export HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1

"$PYSPARK_DRIVER_PYTHON" -m scripts.run_pipeline --config conf/dataproc.yaml \
  --run-id worker-runtime-check --utility python
```

The application archive preserves `common/`, stage packages, and contract
files as an unpacked tree on workers. Native packages use the localized
environment. The model path is relative to each worker's YARN working
directory. The probe exercises `mapInPandas`, worker imports and an offline
normalized 384-dimensional MiniLM output. It verifies the placements that
executed the probe. Use an identical archive and revisions for actual runs.
The model is cached per Python worker. Enable worker reuse and, for one
model process per executor, configure one concurrent Python task per executor
by setting `spark.task.cpus` to the executor core count. Verify the settings
and available memory on the actual YARN profile.
[Spark Python dependency packaging](https://spark.apache.org/docs/3.5.7/api/python/user_guide/python_packaging.html) ·
[Spark 3.5.3 YARN executor environment](https://raw.githubusercontent.com/apache/spark/v3.5.3/resource-managers/yarn/src/main/scala/org/apache/spark/deploy/yarn/ExecutorRunnable.scala)

## 5. Run the teammate-dependent pipeline

Rebuild the integration bundle, select an authorized profile and an isolated
warehouse or verified derived inputs, and confirm the writer's staging and
ledger permissions. The default launcher serves LSH. Run the two baseline
selectors separately under the same run ID and profile before analysis.

```bash
"$PYSPARK_DRIVER_PYTHON" -m scripts.run_pipeline --config conf/dataproc.yaml \
  --run-id "$PRISMALAKE_RUN_ID"
```

The launcher verifies the selected entry points before submission. After a
confirmed publish, inspect the intended run using the permitted serving login:

```bash
psql -X -W -v ON_ERROR_STOP=1 -U "$REMOTE_POSTGRES_WRITE_USER" \
  -c 'BEGIN READ ONLY; SELECT run_id, count(*) FROM prismalake.latest_matches GROUP BY run_id; ROLLBACK;'
```

Keep Airflow local until standalone Dataproc execution succeeds.
`unset REMOTE_POSTGRES_READ_PASSWORD REMOTE_POSTGRES_WRITE_PASSWORD` when done.
