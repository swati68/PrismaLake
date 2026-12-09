# Source on the Dataproc master with Bash.
set +x
umask 077
export PL_BENCH_DIR="$HOME/prismalake-final-bench-20261209"
export PL_SAMPLE_DEPLOY="$HOME/prismalake-supabase.iosXEYBq/prismalake-dataproc"
export PL_SAMPLE_RUN=djinni-20261209T044149-4adc56
source "$PL_SAMPLE_DEPLOY/.airflow-supabase.env" || return
export PL_ORIGINAL_LAKE="$PRISMALAKE_HDFS_RUNS/$PL_SAMPLE_RUN/source"
export PL_BENCH_HDFS="${PRISMALAKE_HDFS_RUNS%/*}/prismalake-final-bench-20261209"
export DATAPROC_ICEBERG_WAREHOUSE_1X="$PL_BENCH_HDFS/derived-1x"
export DATAPROC_ICEBERG_WAREHOUSE_10X="$PL_BENCH_HDFS/scale-10x"
export DATAPROC_ICEBERG_WAREHOUSE_100X="$PL_BENCH_HDFS/scale-100x"
export PL_SOURCE_SCHEMA=app_seed42_200 PL_SERVING_SCHEMA=prismalake_seed42_200
export REMOTE_POSTGRES_PORT=5432 REMOTE_POSTGRES_DATABASE=postgres
export REMOTE_POSTGRES_JDBC_URL="jdbc:postgresql://$REMOTE_POSTGRES_HOST:5432/postgres"
export REMOTE_POSTGRES_SSLMODE=verify-full REMOTE_POSTGRES_SSLROOTCERT=supabase-root.crt
export DATAPROC_NUM_EXECUTORS=4 PRISMALAKE_FIXED_EXECUTORS=true
export PRISMALAKE_SOURCE_JDBC_PARTITIONS=1 PRISMALAKE_SERVING_JDBC_PARTITIONS=1
export PYSPARK_DRIVER_PYTHON="$PL_SAMPLE_DEPLOY/python311/bin/python3"
export PRISMALAKE_MODEL_PATH="$PL_SAMPLE_DEPLOY/minilm_model"
export PRISMALAKE_EXECUTOR_MODEL_PATH=./minilm_model
export PRISMALAKE_EXECUTOR_PYTHONPATH=./prismalake_code/prismalake-dataproc
export PYSPARK_PYTHON=./python_env/bin/python3
export HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1
export PL_BENCH_BUNDLE="$HOME/prismalake-final-benchmark-r2.tar.gz"

cd "$PL_BENCH_DIR/prismalake-dataproc" || return
install -m 600 "$PL_SAMPLE_DEPLOY/supabase-root.crt" supabase-root.crt || return
export PRISMALAKE_SPARK_FILES="$PWD/supabase-root.crt"
source scripts/dataproc-env.sh || return
mkdir -p "$PL_BENCH_DIR/evidence" || return

bench_stage_code() (
  set -e -o pipefail
  local stage="$PL_BENCH_HDFS/staging" code="${PL_BENCH_BUNDLE##*/}"
  hdfs dfs -Dfs.permissions.umask-mode=077 -mkdir -p "$stage"
  hdfs dfs -chmod 700 "$PL_BENCH_HDFS" "$stage"
  if hdfs dfs -test -e "$stage/$code"; then
    test "$(hdfs dfs -cat "$stage/$code" | sha256sum | cut -d' ' -f1)" = \
      "$(sha256sum "$PL_BENCH_BUNDLE" | cut -d' ' -f1)"
  else
    hdfs dfs -put "$PL_BENCH_BUNDLE" "$stage/$code"
  fi
  hdfs dfs -chmod 600 "$stage/$code"
)

bench_use_staged_code() {
  local original="$PRISMALAKE_HDFS_RUNS/$PL_SAMPLE_RUN/staging"
  export PRISMALAKE_SPARK_ARCHIVES="$PL_BENCH_HDFS/staging/${PL_BENCH_BUNDLE##*/}#prismalake_code,$original/python311-linux-x86_64.tar.gz#python_env,$original/minilm-fa97f6e.tar.gz#minilm_model"
}

bench_profile() {
  "$PYSPARK_DRIVER_PYTHON" - "$1" "$2" <<'PY'
import json
import os
import sys
from pathlib import Path

import yaml

kind, factor = sys.argv[1:]
base = Path(os.environ["PL_SAMPLE_DEPLOY"]) / "conf/dataproc-supabase-sample.yaml"
profile = yaml.safe_load(base.read_text())
if kind != "original":
    profile["spark"]["conf"].update({
        "spark.executor.cores": 1,
        "spark.task.cpus": 1,
        "spark.executor.memory": "6g",
        "spark.executor.memoryOverhead": "2g",
        "spark.sql.shuffle.partitions": 256,
        "spark.sql.adaptive.enabled": False,
        "spark.scheduler.minRegisteredResourcesRatio": 1.0,
    })
if factor != "1":
    scale = yaml.safe_load(Path(f"conf/scale_{factor}x.yaml").read_text())
    source = yaml.safe_load(Path("conf/scale_1x.yaml").read_text())["scale"]
    profile.update(catalog=scale["catalog"], scale={**source, **scale["scale"]})
    if kind == "generate":
        snapshots = {"lake.candidates": 8361616231684261528, "lake.jobs": 4096277430063070525}
    else:
        results = Path(os.environ["PL_BENCH_DIR"]) / f"evidence/scale-{factor}x.json"
        manifest = json.loads(results.read_text())
        snapshots = {table: result["output_snapshot_id"] for table, result in manifest["tables"].items()}
    profile["inputs"] = {"snapshots": snapshots}
name = Path(f"conf/final-{kind}-{factor}x.yaml")
data = yaml.safe_dump(profile, sort_keys=False)
if name.exists() and name.read_text() != data:
    raise SystemExit(f"Refusing to replace existing profile {name}")
name.write_text(data)
PY
}

bench_case() (
  set -e
  benchmark=$1 factor=$2 executors=$3
  shift 3
  bench_profile measure "$factor"
  export DATAPROC_NUM_EXECUTORS="$executors"
  export DATAPROC_ICEBERG_WAREHOUSE="$PL_ORIGINAL_LAKE"
  if [[ $factor == 1 ]]; then
    export DATAPROC_ICEBERG_WAREHOUSE="$PL_BENCH_HDFS/source-1x"
  fi
  export PL_SERVING_SCHEMA="prismalake_bench_${factor}x_e$executors"
  data_kind=synthetic
  [[ $factor != 1 ]] || data_kind=real-sample
  run_id="final-seed42-${factor}x-e$executors"
  "$PYSPARK_DRIVER_PYTHON" -m scripts.benchmark_pipeline \
    --benchmark "$benchmark" --config "conf/final-measure-${factor}x.yaml" \
    --run-id "$run_id" --dataset "Djinni seed-42 200/200 base, ${factor}x" --data-kind "$data_kind" \
    --input-artifact "$PL_SAMPLE_DEPLOY/input/report.json" \
    --output "$PL_BENCH_DIR/evidence/$run_id.json" "$@"
)

bench_init_serving() {
  "$PYSPARK_DRIVER_PYTHON" - "$@" <<'PY'
import getpass
import os
import re
import sys

import psycopg
from psycopg import sql

schemas = sys.argv[1:]
if not schemas or not all(re.fullmatch(r"prismalake_bench_(1|10|100)x_e(2|4|8)", name) for name in schemas):
    raise SystemExit("Pass isolated benchmark schema names")
writer, project = os.environ["REMOTE_POSTGRES_WRITE_USER"].split(".", 1)
with psycopg.connect(
    host=os.environ["REMOTE_POSTGRES_HOST"], port=5432, dbname="postgres",
    user=f"postgres.{project}", password=getpass.getpass("Supabase database admin password: "),
    sslmode="verify-full", sslrootcert="supabase-root.crt", connect_timeout=10,
) as connection:
    ddl = open("contracts/postgres.sql", encoding="utf-8").read()
    statements = [part.strip() for part in ddl.split(";") if "prismalake." in part]
    for name in schemas:
        identifier = sql.Identifier(name)
        connection.execute(sql.SQL("CREATE SCHEMA {}").format(identifier))
        for statement in statements:
            connection.execute(statement.replace("prismalake.", f"{name}."))
        for privilege, relation in (
            ("SELECT, INSERT", "published_runs"), ("SELECT", "latest_matches"),
            ("SELECT, INSERT, UPDATE", "matches"),
        ):
            connection.execute(sql.SQL("GRANT {} ON {}.{} TO {}").format(
                sql.SQL(privilege), identifier, sql.Identifier(relation), sql.Identifier(writer),
            ))
        connection.execute(sql.SQL("GRANT USAGE, CREATE ON SCHEMA {} TO {}").format(
            identifier, sql.Identifier(writer),
        ))
        print("Initialized", name)
PY
}
