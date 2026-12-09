# Source from the extracted archive root in Bash.
_prismalake_configure_supabase() {
  local pooler_ca project_ref
  umask 077
  set +x
  _pl_prepare_archives || return
  export PYSPARK_DRIVER_PYTHON="$PWD/python311/bin/python3"
  source scripts/dataproc-env.sh || return
  read -r -p 'Existing Supabase session pooler host: ' REMOTE_POSTGRES_HOST || return
  read -r -p 'Existing Supabase project reference: ' project_ref || return
  read -r -p 'Reader role [prismalake_reader]: ' PL_READER_ROLE || return
  read -r -p 'Loader role [prismalake_loader]: ' PL_LOADER_ROLE || return
  read -r -p 'Writer role [prismalake_writer]: ' PL_WRITER_ROLE || return
  read -r -p 'Existing trusted Supabase CA PEM absolute path: ' pooler_ca || return
  PL_READER_ROLE=${PL_READER_ROLE:-prismalake_reader}
  PL_LOADER_ROLE=${PL_LOADER_ROLE:-prismalake_loader}
  PL_WRITER_ROLE=${PL_WRITER_ROLE:-prismalake_writer}
  PL_SAMPLE_SUFFIX=${PL_SAMPLE_SUFFIX:-seed42_200}
  PL_RUN_ID=${PL_RUN_ID:-djinni-$(date -u +%Y%m%dT%H%M%S)-$(openssl rand -hex 3)}
  [[ $REMOTE_POSTGRES_HOST =~ ^[A-Za-z0-9.-]+\.pooler\.supabase\.com$ &&
     $project_ref =~ ^[a-z0-9]+$ && $PL_SAMPLE_SUFFIX =~ ^[a-z][a-z0-9_]{0,29}$ &&
     $PL_RUN_ID =~ ^[A-Za-z0-9_-]{1,128}$ && -r $pooler_ca ]] || return 1
  local login
  for login in "$PL_READER_ROLE" "$PL_LOADER_ROLE" "$PL_WRITER_ROLE"; do
    [[ $login =~ ^[a-z][a-z0-9_]{0,39}$ ]] || return 1
  done
  [[ $PL_READER_ROLE != "$PL_LOADER_ROLE" && $PL_READER_ROLE != "$PL_WRITER_ROLE" &&
     $PL_LOADER_ROLE != "$PL_WRITER_ROLE" && $PL_READER_ROLE != postgres &&
     $PL_LOADER_ROLE != postgres && $PL_WRITER_ROLE != postgres ]] || return 1
  if [[ ! $pooler_ca -ef supabase-root.crt ]]; then
    install -m 600 -- "$pooler_ca" supabase-root.crt || return
  fi
  export PL_PROJECT_REF="$project_ref" PL_READER_ROLE PL_LOADER_ROLE PL_WRITER_ROLE PL_RUN_ID
  export PL_SOURCE_SCHEMA="app_$PL_SAMPLE_SUFFIX" PL_SERVING_SCHEMA="prismalake_$PL_SAMPLE_SUFFIX"
  export REMOTE_POSTGRES_HOST REMOTE_POSTGRES_PORT=5432 REMOTE_POSTGRES_DATABASE=postgres
  export REMOTE_POSTGRES_READ_USER="$PL_READER_ROLE.$project_ref"
  export REMOTE_POSTGRES_WRITE_USER="$PL_WRITER_ROLE.$project_ref"
  export PL_LOADER_USER="$PL_LOADER_ROLE.$project_ref"
  export REMOTE_POSTGRES_JDBC_URL="jdbc:postgresql://$REMOTE_POSTGRES_HOST:5432/postgres"
  export REMOTE_POSTGRES_SSLMODE=verify-full REMOTE_POSTGRES_SSLROOTCERT=supabase-root.crt
  export PGHOST="$REMOTE_POSTGRES_HOST" PGPORT=5432 PGDATABASE=postgres PGSSLMODE=verify-full
  export PGSSLROOTCERT="$PWD/supabase-root.crt" PRISMALAKE_SPARK_FILES="$PWD/supabase-root.crt"
  unset PGPASSWORD REMOTE_POSTGRES_READ_PASSWORD REMOTE_POSTGRES_WRITE_PASSWORD
  local hdfs_uri
  hdfs_uri=$(hdfs getconf -confKey fs.defaultFS) || return
  [[ $hdfs_uri == hdfs://?* ]] || return 1
  export PL_HDFS_RUN="${hdfs_uri%/}/user/$(id -un)/prismalake-supabase/$PL_RUN_ID"
  export DATAPROC_ICEBERG_WAREHOUSE="$PL_HDFS_RUN/source"
  export DATAPROC_NUM_EXECUTORS=${DATAPROC_NUM_EXECUTORS:-2} PRISMALAKE_FIXED_EXECUTORS=true
  export PRISMALAKE_SOURCE_JDBC_PARTITIONS=1 PRISMALAKE_SERVING_JDBC_PARTITIONS=1
  export PL_PROFILE=conf/dataproc-supabase-sample.yaml
  export PL_LOG_DIR="$PWD/logs/$PL_RUN_ID"
  mkdir -p "$PL_LOG_DIR" || return
  _pl_localize_workers || return
  printf 'Run %s\nWarehouse %s\nSupabase schemas %s and %s\n' \
    "$PL_RUN_ID" "$DATAPROC_ICEBERG_WAREHOUSE" "$PL_SOURCE_SCHEMA" "$PL_SERVING_SCHEMA"
}

admin_psql() {
  psql -X -W -v ON_ERROR_STOP=1 -U "postgres.$PL_PROJECT_REF" \
    -v source_schema="$PL_SOURCE_SCHEMA" -v serving_schema="$PL_SERVING_SCHEMA" \
    -v reader_role="$PL_READER_ROLE" -v loader_role="$PL_LOADER_ROLE" \
    -v writer_role="$PL_WRITER_ROLE" "$@"
}

run() {
  "$PYSPARK_DRIVER_PYTHON" -m scripts.run_pipeline --config "$PL_PROFILE" --run-id "$PL_RUN_ID" "$@"
}


_pl_archive_digest() {
  awk -v file="$1" '$2 == file { print $1; matches++ } END { if (matches != 1) exit 1 }' "$PL_UPLOAD_DIR/SHA256SUMS.supabase-r2"
}

_pl_verify_archive() {
  local digest
  digest=$(_pl_archive_digest "$1") || return
  printf '%s  %s\n' "$digest" "$PL_UPLOAD_DIR/$1" | sha256sum -c -
}

_pl_extract_archive() {
  local archive=$1 destination=$2 digest temporary
  digest=$(_pl_archive_digest "$archive") || return
  if [[ -e $destination ]]; then
    [[ -r $destination/.archive-sha256 && $(<"$destination/.archive-sha256") == "$digest" ]] || {
      printf 'Existing %s is not the verified %s. Use a fresh extraction directory.\n' "$destination" "$archive" >&2
      return 1
    }
    return
  fi
  temporary=$(mktemp -d "$PWD/.unpack.XXXXXXXX") || return
  tar -xzf "$PL_UPLOAD_DIR/$archive" -C "$temporary" &&
    printf '%s\n' "$digest" > "$temporary/.archive-sha256" &&
    mv -T -- "$temporary" "$destination"
}

_pl_prepare_archives() {
  export PL_UPLOAD_DIR=${PL_UPLOAD_DIR:-$HOME}
  PL_CODE_ARCHIVE=prismalake-supabase-5cbbacf-r2.tar.gz
  PL_RUNTIME_ARCHIVE=python311-linux-x86_64.tar.gz
  PL_MODEL_ARCHIVE=minilm-fa97f6e.tar.gz
  PL_SAMPLE_ARCHIVE=${PL_SAMPLE_ARCHIVE:-djinni-seed42-200.tar.gz}
  [[ $PL_UPLOAD_DIR == /* && $PL_SAMPLE_ARCHIVE =~ ^[a-zA-Z0-9_.-]+\.tar\.gz$ &&
     $(uname -m) == x86_64 ]] || {
    printf 'Use an absolute upload directory, an archive basename, and a Linux x86-64 master.\n' >&2
    return 1
  }
  getconf GNU_LIBC_VERSION | awk '{ split($2, v, "."); exit !(v[1] > 2 || (v[1] == 2 && v[2] >= 28)) }' || {
    printf 'The portable wheels require glibc 2.28 or newer.\n' >&2
    return 1
  }
  local archive
  for archive in "$PL_CODE_ARCHIVE" "$PL_RUNTIME_ARCHIVE" "$PL_MODEL_ARCHIVE" "$PL_SAMPLE_ARCHIVE"; do
    _pl_verify_archive "$archive" || return
  done
  _pl_extract_archive "$PL_RUNTIME_ARCHIVE" python311 &&
    _pl_extract_archive "$PL_MODEL_ARCHIVE" minilm_model &&
    _pl_extract_archive "$PL_SAMPLE_ARCHIVE" input || return
  [[ $(<minilm_model/REVISION) == fa97f6e7cb1a59073dff9e6b13e2715cf7475ac9 ]]
}

_pl_localize_workers() {
  local stage="$PL_HDFS_RUN/staging" archive digest seen
  hdfs dfs -Dfs.permissions.umask-mode=077 -mkdir -p "$stage" || return
  hdfs dfs -chmod 700 "$PL_HDFS_RUN" "$stage" || return
  for archive in "$PL_CODE_ARCHIVE" "$PL_RUNTIME_ARCHIVE" "$PL_MODEL_ARCHIVE"; do
    if hdfs dfs -test -e "$stage/$archive"; then
      digest=$(_pl_archive_digest "$archive") || return
      seen=$(set -o pipefail; hdfs dfs -cat "$stage/$archive" | sha256sum) || return
      [[ ${seen%% *} == "$digest" ]] || {
        printf 'Staged archive differs from verified upload: %s\n' "$stage/$archive" >&2
        return 1
      }
    else
      hdfs dfs -put "$PL_UPLOAD_DIR/$archive" "$stage/$archive" || return
    fi
    hdfs dfs -chmod 600 "$stage/$archive" || return
  done
  export PRISMALAKE_SPARK_ARCHIVES="$stage/$PL_CODE_ARCHIVE#prismalake_code,$stage/$PL_RUNTIME_ARCHIVE#python_env,$stage/$PL_MODEL_ARCHIVE#minilm_model"
  export PRISMALAKE_EXECUTOR_PYTHONPATH=./prismalake_code/prismalake-dataproc
  export PYSPARK_PYTHON=./python_env/bin/python3
  export PRISMALAKE_MODEL_PATH="$PWD/minilm_model" PRISMALAKE_EXECUTOR_MODEL_PATH=./minilm_model
  export HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1
}

pl_init() {
  admin_psql --single-transaction -f sample-init.sql
}

_pl_passwords() {
  if [[ -z ${REMOTE_POSTGRES_READ_PASSWORD:-} ]]; then
    read -rs -p 'Supabase reader password: ' REMOTE_POSTGRES_READ_PASSWORD || return
    printf '\n'
  fi
  if [[ -z ${REMOTE_POSTGRES_WRITE_PASSWORD:-} ]]; then
    read -rs -p 'Supabase writer password: ' REMOTE_POSTGRES_WRITE_PASSWORD || return
    printf '\n'
  fi
  export REMOTE_POSTGRES_READ_PASSWORD REMOTE_POSTGRES_WRITE_PASSWORD
}

pl_check() {
  _pl_passwords || return
  (set -o pipefail
   run --utility jdbc --role serving 2>&1 | tee "$PL_LOG_DIR/serving-writer-tls.log" &&
   run --utility python 2>&1 | tee "$PL_LOG_DIR/worker-model.log")
}

_pl_source_counts() {
  PGPASSWORD="$REMOTE_POSTGRES_READ_PASSWORD" psql -X -w -At -v ON_ERROR_STOP=1 \
    -U "$REMOTE_POSTGRES_READ_USER" -c "
    SELECT (SELECT count(*) FROM $PL_SOURCE_SCHEMA.candidates),
           (SELECT count(*) FROM $PL_SOURCE_SCHEMA.jobs),
           (SELECT count(*) FROM $PL_SOURCE_SCHEMA.candidates WHERE NOT is_deleted),
           (SELECT count(*) FROM $PL_SOURCE_SCHEMA.jobs WHERE NOT is_deleted);"
}

pl_load() (
  set -e -o pipefail
  _pl_passwords
  expected=$("$PYSPARK_DRIVER_PYTHON" -c '
import json
from pathlib import Path
report = json.loads(Path("input/report.json").read_text())
assert report["mode"] == "sample" and report["sampling"]["seed"] == 42
c, j = (report["tables"][f"app.{entity}"]["final_rows"] for entity in ("candidates", "jobs"))
assert type(c) is int and c > 0 and type(j) is int and j > 0
print(f"{c}|{j}|{c}|{j}")
')
  observed=$(_pl_source_counts)
  case "$observed" in
    '0|0|0|0') operation=load ;;
    "$expected") operation=validate ;;
    *) printf 'Unexpected source counts (%s). Use a fresh sample suffix.\n' "$observed" >&2; exit 1 ;;
  esac
  "$PYSPARK_DRIVER_PYTHON" -m scripts.load_djinni --config "$PL_PROFILE" \
    --loader-user "$PL_LOADER_USER" "$operation" --mode sample --input "$PWD/input" |
    tee "$PL_LOG_DIR/load.json"
  [[ $(_pl_source_counts) == "$expected" ]]
)

pl_serve() (
  set -o pipefail
  run 2>&1 | tee "$PL_LOG_DIR/serving.log"
)

pl_eval() (
  set -e -o pipefail
  run --stage match --matcher keyword 2>&1 | tee "$PL_LOG_DIR/keyword.log"
  run --stage match --matcher exact 2>&1 | tee "$PL_LOG_DIR/exact.log"
  run --stage analyze 2>&1 | tee "$PL_LOG_DIR/analyze.log"
)


pl_export() (
  set -e -o pipefail
  _pl_passwords
  audit=$(mktemp -d "$PWD/.export.XXXXXXXX")
  "$PYSPARK_DRIVER_PYTHON" - "$PL_PROFILE" "$PL_RUN_ID" "$audit" > "$audit/verification.json" <<'PY'
import json
import sys
from pathlib import Path

from psycopg import sql
from psycopg.rows import dict_row

from analysis.results import ANALYSIS_TABLES
from common.config import load_config, table_name
from common.digest import compute_run_digest_from_rows
from common.jdbc import connect

profile, run_id, output = sys.argv[1:]
config = load_config(profile)

def rows(conn, name):
    table = sql.Identifier(*table_name(config, f"prismalake.{name}").split("."))
    return conn.execute(sql.SQL("SELECT * FROM {} WHERE run_id = %s").format(table), (run_id,)).fetchall()

with connect(config, "serving", row_factory=dict_row) as connection:
    connection.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
    connection.execute("SET LOCAL extra_float_digits = 3")
    [ledger] = rows(connection, "published_runs")
    served = rows(connection, "latest_matches")
    [analysis] = rows(connection, "analysis_runs")
    events = [event for event in rows(connection, "analysis_stage_timings") if event["status"] == "SUCCEEDED"]

    for logical in ("prismalake.published_runs", *ANALYSIS_TABLES):
        table = sql.Identifier(*table_name(config, logical).split("."))
        query = sql.SQL(
            "COPY (SELECT * FROM {} WHERE run_id = %s) TO STDOUT WITH CSV HEADER"
        ).format(table)
        path = Path(output) / f"{logical.split('.')[1]}.csv"
        with path.open("wb") as handle, connection.cursor().copy(query, (run_id,)) as stream:
            for chunk in stream:
                handle.write(chunk)


assert len(served) == ledger["row_count"] > 0
assert all(row["matcher"] == "lsh" and 1 <= row["rank"] <= 50 and
           0 <= row["score_low"] <= row["final_score"] <= row["score_high"] <= 1 for row in served)
assert compute_run_digest_from_rows(served) == ledger["content_sha256"]
assert all(analysis[name] for name in ("candidates_snapshot_id", "jobs_snapshot_id",
                                      "candidate_features_snapshot_id", "matches_snapshot_id"))
assert not analysis["is_synthetic"]
assert {(event["stage"], event["matcher"]) for event in events} >= {
    ("ingest", None), ("features", None), ("publish", None),
    ("match", "lsh"), ("match", "keyword"), ("match", "exact"),
}
assert any(event["stage"] == "publish" and event["input_snapshot_id"] == ledger["input_snapshot_id"] for event in events)
print(json.dumps({"publication": ledger, "analysis": analysis, "successful_stage_attempts": len(events)},
                 indent=2, default=str))
PY
  "$PYSPARK_DRIVER_PYTHON" -m analysis.charts --config "$PL_PROFILE" \
    --run-id "$PL_RUN_ID" --out "$audit/charts"
  local archive
  archive=$(mktemp "$PWD/../$PL_RUN_ID-results.XXXXXXXX.tar.gz")
  tar -czf "$archive" -C "$audit" .
  printf 'Verified and exported: %s\n' "$archive"
)

_prismalake_configure_supabase "$@"
