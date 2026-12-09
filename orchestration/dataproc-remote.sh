#!/usr/bin/env bash
# Runs on the master, under the existing deployment account.
set +x
set -euo pipefail
umask 077
cd "$1"
operation=$2
settings="$PWD/.airflow-supabase.env"

configure() {
  local staged_run=$1 host project reader writer read_password write_password nameservice stage tmp
  [[ $staged_run =~ ^[A-Za-z0-9_-]{1,128}$ ]]
  read -r -p 'Existing Supabase session pooler host: ' host
  read -r -p 'Supabase project reference: ' project
  read -r -p 'Source reader role [prismalake_reader]: ' reader
  read -r -p 'Serving writer role [prismalake_writer]: ' writer
  reader=${reader:-prismalake_reader}
  writer=${writer:-prismalake_writer}
  [[ $host =~ ^[A-Za-z0-9.-]+\.pooler\.supabase\.com$ && $project =~ ^[a-z0-9]+$ ]]
  [[ $reader =~ ^[a-z][a-z0-9_]{0,39}$ && $writer =~ ^[a-z][a-z0-9_]{0,39}$ ]]
  [[ $reader != postgres && $writer != postgres && $reader != "$writer" ]]
  nameservice=$(hdfs getconf -confKey fs.defaultFS)
  [[ $nameservice == hdfs://?* && -s supabase-root.crt && -x python311/bin/python3 ]]
  stage="${nameservice%/}/user/$(id -un)/prismalake-supabase/$staged_run/staging"
  for archive in prismalake-supabase-5cbbacf-r2.tar.gz python311-linux-x86_64.tar.gz minilm-fa97f6e.tar.gz; do
    hdfs dfs -test -r "$stage/$archive"
  done
  read -rs -p 'Reader password: ' read_password; printf '\n'
  read -rs -p 'Writer password: ' write_password; printf '\n'
  [[ -n $read_password && -n $write_password ]]
  tmp=$(mktemp "$PWD/.airflow-supabase.XXXXXXXX")
  {
    printf 'export REMOTE_POSTGRES_HOST=%q\n' "$host"
    printf 'export REMOTE_POSTGRES_READ_USER=%q\n' "$reader.$project"
    printf 'export REMOTE_POSTGRES_WRITE_USER=%q\n' "$writer.$project"
    printf 'export REMOTE_POSTGRES_READ_PASSWORD=%q\n' "$read_password"
    printf 'export REMOTE_POSTGRES_WRITE_PASSWORD=%q\n' "$write_password"
    printf 'export PRISMALAKE_HDFS_RUNS=%q\n' "${nameservice%/}/user/$(id -un)/prismalake-supabase"
    printf 'export PRISMALAKE_SPARK_ARCHIVES=%q\n' "$stage/prismalake-supabase-5cbbacf-r2.tar.gz#prismalake_code,$stage/python311-linux-x86_64.tar.gz#python_env,$stage/minilm-fa97f6e.tar.gz#minilm_model"
  } > "$tmp"
  mv -f -- "$tmp" "$settings"
  printf 'Saved private serving settings in %s\n' "$settings"
}

case "$operation" in
  probe)
    hostname
    whoami
    test "$(command -v spark-submit)" = /usr/bin/spark-submit
    command -v spark-submit
    test -r conf/dataproc-supabase-sample.yaml
    exit ;;
  configure) configure "$3"; exit ;;
  ingest|features|match|publish) ;;
  *) exit 64 ;;
esac

run_id=$3
[[ $run_id =~ ^[A-Za-z0-9_-]{1,128}$ ]]
if [[ ! -f $settings || -L $settings || $(stat -c '%a:%u' "$settings") != "600:$(id -u)" ]]; then
  printf 'Configure the private Dataproc serving settings first.\n' >&2
  exit 1
fi
source "$settings"
export PATH="/usr/bin:$PATH"
export PYSPARK_DRIVER_PYTHON="$PWD/python311/bin/python3"
source scripts/dataproc-env.sh
export REMOTE_POSTGRES_PORT=5432 REMOTE_POSTGRES_DATABASE=postgres
export REMOTE_POSTGRES_JDBC_URL="jdbc:postgresql://$REMOTE_POSTGRES_HOST:5432/postgres"
export REMOTE_POSTGRES_SSLMODE=verify-full REMOTE_POSTGRES_SSLROOTCERT=supabase-root.crt
export PL_SOURCE_SCHEMA=app_seed42_200 PL_SERVING_SCHEMA=prismalake_seed42_200
export DATAPROC_ICEBERG_WAREHOUSE="$PRISMALAKE_HDFS_RUNS/$run_id/source"
export DATAPROC_NUM_EXECUTORS=2 PRISMALAKE_FIXED_EXECUTORS=true
export PRISMALAKE_SOURCE_JDBC_PARTITIONS=1 PRISMALAKE_SERVING_JDBC_PARTITIONS=1
export PRISMALAKE_SPARK_FILES="$PWD/supabase-root.crt"
export PRISMALAKE_EXECUTOR_PYTHONPATH=./prismalake_code/prismalake-dataproc
export PYSPARK_PYTHON=./python_env/bin/python3
export PRISMALAKE_MODEL_PATH="$PWD/minilm_model" PRISMALAKE_EXECUTOR_MODEL_PATH=./minilm_model
export HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1
exec "$PYSPARK_DRIVER_PYTHON" -m scripts.run_pipeline --config conf/dataproc-supabase-sample.yaml \
  --run-id "$run_id" --stage "$operation"
