#!/usr/bin/env bash
set -euo pipefail
psql --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" --set=ON_ERROR_STOP=1 \
  --set=source_password="$LOCAL_SOURCE_PASSWORD" \
  --set=serving_password="$LOCAL_SERVING_PASSWORD" \
  --set=airflow_password="$LOCAL_AIRFLOW_DB_PASSWORD" <<'SQL'
CREATE ROLE prismalake_reader LOGIN PASSWORD :'source_password';
CREATE ROLE prismalake_writer LOGIN PASSWORD :'serving_password';
CREATE ROLE airflow LOGIN PASSWORD :'airflow_password';
CREATE DATABASE airflow OWNER airflow;
CREATE EXTENSION IF NOT EXISTS vector;
SQL
psql --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" --set=ON_ERROR_STOP=1 --file=/contracts/postgres.sql
psql --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" --set=ON_ERROR_STOP=1 <<'SQL'
GRANT USAGE ON SCHEMA app TO prismalake_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA app TO prismalake_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA app GRANT SELECT ON TABLES TO prismalake_reader;
GRANT USAGE, CREATE ON SCHEMA prismalake TO prismalake_writer;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA prismalake TO prismalake_writer;
REVOKE UPDATE, DELETE, TRUNCATE ON prismalake.published_runs FROM prismalake_writer;
ALTER DEFAULT PRIVILEGES IN SCHEMA prismalake GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO prismalake_writer;
SQL
