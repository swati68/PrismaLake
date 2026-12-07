#!/usr/bin/env bash
set -euo pipefail
target_db=$POSTGRES_DB
if [[ $# -eq 0 ]]; then
  psql --username "$POSTGRES_USER" --dbname "$target_db" --set=ON_ERROR_STOP=1 \
    --set=source_password="$LOCAL_SOURCE_PASSWORD" \
    --set=serving_password="$LOCAL_SERVING_PASSWORD" \
    --set=airflow_password="$LOCAL_AIRFLOW_DB_PASSWORD" <<'SQL'
CREATE ROLE prismalake_reader LOGIN PASSWORD :'source_password';
CREATE ROLE prismalake_writer LOGIN PASSWORD :'serving_password';
CREATE ROLE airflow LOGIN PASSWORD :'airflow_password';
CREATE DATABASE airflow OWNER airflow;
SQL
elif [[ $# -eq 2 && $1 == --database-only && $2 =~ ^[a-z][a-z0-9_]{0,62}$ ]]; then
  target_db=$2
  createdb --username "$POSTGRES_USER" "$target_db"
else
  printf '%s\n' 'Usage: init-postgres.sh [--database-only NEW_DATABASE]' >&2
  exit 64
fi
psql --username "$POSTGRES_USER" --dbname "$target_db" --set=ON_ERROR_STOP=1 \
  --single-transaction --command 'CREATE EXTENSION IF NOT EXISTS vector' \
  --file=/contracts/postgres.sql --file=- <<'SQL'
GRANT USAGE ON SCHEMA app TO prismalake_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA app TO prismalake_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA app GRANT SELECT ON TABLES TO prismalake_reader;
GRANT USAGE, CREATE ON SCHEMA prismalake TO prismalake_writer;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA prismalake TO prismalake_writer;
REVOKE UPDATE, DELETE, TRUNCATE ON prismalake.published_runs FROM prismalake_writer;
ALTER DEFAULT PRIVILEGES IN SCHEMA prismalake GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO prismalake_writer;
SQL
