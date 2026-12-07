# Source from the extracted deployment root in Bash after selecting driver Python.
_prismalake_find_jar() {
  local file=$1 dir path
  for dir in "$HOME/.ivy2/jars" "$HOME/.ivy2.5.2/jars" "$HOME/.m2/repository" \
      "$SPARK_HOME/jars" "$HOME"; do
    [[ -d "$dir" ]] || continue
    path=$(find "$dir" \( -type f -o -type l \) \
      \( -name "$file" -o -name "*_$file" \) -print -quit 2>/dev/null)
    if [[ -n "$path" && -r "$path" ]]; then printf '%s\n' "$path"; return; fi
  done
  printf 'Cannot find cached %s; set its verified JAR path.\n' "$file" >&2
  return 1
}

_prismalake_dataproc_env() {
  local launcher py4j
  launcher=$(command -v spark-submit) || return
  SPARK_HOME=${SPARK_HOME:-$(dirname "$(dirname "$(readlink -f "$launcher")")")}
  if [[ ! -d "$SPARK_HOME/python" ]]; then
    printf 'Set SPARK_HOME to the verified Spark installation.\n' >&2
    return 1
  fi
  for py4j in "$SPARK_HOME"/python/lib/py4j-*-src.zip; do
    [[ -r "$py4j" ]] && break
  done
  if [[ ! -r "$py4j" ]]; then
    printf 'Cannot find the bundled Py4J archive under SPARK_HOME.\n' >&2
    return 1
  fi
  PYSPARK_DRIVER_PYTHON=${PYSPARK_DRIVER_PYTHON:-$(command -v python3)} || return
  PYTHONPATH="$PWD:$SPARK_HOME/python:$SPARK_HOME/python/lib/pyspark.zip:$py4j${PYTHONPATH:+:$PYTHONPATH}"
  export SPARK_HOME PYSPARK_DRIVER_PYTHON PYTHONPATH
  "$PYSPARK_DRIVER_PYTHON" -c 'import yaml, psycopg, jsonschema, pyspark' || return
  DATAPROC_ICEBERG_JAR=${DATAPROC_ICEBERG_JAR:-$(_prismalake_find_jar iceberg-spark-runtime-3.5_2.12-1.8.1.jar)} || return
  DATAPROC_POSTGRES_JAR=${DATAPROC_POSTGRES_JAR:-$(_prismalake_find_jar postgresql-42.7.8.jar)} || return
  export DATAPROC_ICEBERG_JAR DATAPROC_POSTGRES_JAR
  printf 'Iceberg: %s\nPostgreSQL JDBC: %s\n' "$DATAPROC_ICEBERG_JAR" "$DATAPROC_POSTGRES_JAR"
}

_prismalake_dataproc_env
