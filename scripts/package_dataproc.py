"""Build the allowlisted Dataproc deployment archive from the current working tree."""

import argparse
import io
import json
import tarfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ARCHIVE_ROOT = "prismalake-dataproc"
FILES = [
    "conf/base.yaml",
    "conf/dataproc.yaml",
    "conf/dataproc-ingest.yaml",
    "conf/scale_1x.yaml",
    "conf/scale_10x.yaml",
    "conf/scale_100x.yaml",
    "contracts/iceberg.sql",
    "contracts/postgres.sql",
    "scripts/dataproc-env.sh",
    "scripts/dataproc_preflight.py",
    "scripts/dataproc_probe.py",
    "scripts/benchmark_pipeline.py",
    "scripts/benchmark_postgres.py",
    "scripts/benchmark_recall.py",
    "scripts/benchmark_results.py",
    "scripts/generate_scale.py",
    "scripts/load_djinni.py",
    "scripts/pipeline_status.py",
    "scripts/run_pipeline.py",
    "scripts/package_dataproc.py",
    "scripts/verify_dataproc_ingest.py",
    "docs/dataproc.md",
    "infrastructure/fetch_model.py",
]
DRIVER_PACKAGES = {
    "attrs",
    "jsonschema",
    "jsonschema-specifications",
    "psycopg",
    "psycopg-binary",
    "PyYAML",
    "referencing",
    "rpds-py",
    "typing_extensions",
}


def frozen_source_ddl():
    statements = (ROOT / "contracts/postgres.sql").read_text().split(";")
    source_ddl = [
        statement.strip() + ";"
        for statement in statements
        if statement.lstrip().startswith("CREATE TABLE IF NOT EXISTS app.")
        or (statement.lstrip().startswith("CREATE INDEX IF NOT EXISTS") and " ON app." in statement)
    ]
    if len(source_ddl) != 4:
        raise ValueError("Expected two source tables and two watermark indexes in frozen SQL")
    return source_ddl


def source_sql():
    sql = [
        "\\set ON_ERROR_STOP on",
        "BEGIN;",
        "SET LOCAL lock_timeout = '5s';",
        "SET LOCAL row_security = off;",
        "CREATE SCHEMA IF NOT EXISTS app;",
        *frozen_source_ddl(),
        "LOCK TABLE app.candidates, app.jobs IN ACCESS EXCLUSIVE MODE;",
        reject_if(
            "EXISTS (SELECT FROM app.candidates) OR EXISTS (SELECT FROM app.jobs)",
            "Source tables contain records. No fixtures or grants were applied.",
        ),
        "SELECT NOT EXISTS (SELECT FROM pg_roles WHERE rolname = :'smoke_reader') AS new_reader \\gset",
        "\\if :new_reader",
        'CREATE ROLE :"smoke_reader" LOGIN;',
        "\\password :smoke_reader",
        "\\endif",
        reject_if(
            "has_table_privilege(:'smoke_reader', 'app.candidates', 'INSERT, UPDATE, DELETE, TRUNCATE, TRIGGER') "
            "OR has_table_privilege(:'smoke_reader', 'app.jobs', 'INSERT, UPDATE, DELETE, TRUNCATE, TRIGGER') "
            "OR has_any_column_privilege(:'smoke_reader', 'app.candidates', 'INSERT, UPDATE') "
            "OR has_any_column_privilege(:'smoke_reader', 'app.jobs', 'INSERT, UPDATE')",
            "Choose a reader without source write privileges.",
        ),
        'GRANT USAGE ON SCHEMA app TO :"smoke_reader";',
        'GRANT SELECT ON app.candidates, app.jobs TO :"smoke_reader";',
    ]
    for entity, key, count in SOURCES:
        expected, columns = fixture_query(entity, key, count)
        names = ", ".join(columns)
        sql.append(
            f"INSERT INTO app.{entity} ({names}) SELECT {names} FROM ({expected}) AS fixture;"  # noqa: S608 - entities and columns come from bundled source fixtures
        )
    return "\n".join([*sql, "COMMIT;"]) + "\n"


SOURCES = (("candidates", "candidate_id", 2), ("jobs", "job_id", 1))


def reject_if(condition, message):
    return f"""SELECT ({condition}) AS unsafe \\gset
\\if :unsafe
DO $$ BEGIN RAISE EXCEPTION '{message}'; END $$;
\\endif"""


def smoke_fixture_rows(entity, count):
    lines = (ROOT / f"data/fixtures/app_{entity}.jsonl").read_text().splitlines()[:count]
    if len(lines) != count:
        raise ValueError(f"Insufficient checked-in {entity} fixtures")
    return [{**json.loads(row), "updated_at": "2000-01-01T00:00:00Z"} for row in lines]


def fixture_query(entity, key, count):
    data = smoke_fixture_rows(entity, count)
    payload = json.dumps(data, ensure_ascii=True)
    if "$fixture$" in payload:
        raise ValueError("Unexpected fixture delimiter in source content")
    columns = list(data[0])
    selected = ", ".join(columns)
    query = (
        f"SELECT {selected} FROM jsonb_populate_recordset(NULL::app.{entity}, "  # noqa: S608 - bundled fixtures, fixed entities, checked dollar delimiter
        f"$fixture${payload}$fixture$) ORDER BY {key}"
    )
    return query, columns


def delta_sql():
    sql = [
        "\\set ON_ERROR_STOP on",
        "BEGIN;",
        "SET LOCAL lock_timeout = '5s';",
        "SET LOCAL row_security = off;",
        "LOCK TABLE app.candidates, app.jobs IN ACCESS EXCLUSIVE MODE;",
    ]
    for entity, key, count in SOURCES:
        expected, columns = fixture_query(entity, key, count)
        actual = f"SELECT {', '.join(columns)} FROM app.{entity}"  # noqa: S608 - fixed source fixtures and entities
        sql.append(
            reject_if(
                f"(SELECT jsonb_agg(to_jsonb(actual) ORDER BY {key}) FROM ({actual}) AS actual) "  # noqa: S608 - fixed source keys and locally generated SELECTs
                f"IS DISTINCT FROM (SELECT jsonb_agg(to_jsonb(fixture) ORDER BY {key}) "
                f"FROM ({expected}) AS fixture)",
                f"app.{entity} does not match the initial smoke fixtures. No changes were applied.",
            )
        )
    sql.extend(
        [
            "UPDATE app.candidates SET title = 'Dataproc smoke updated', "
            "updated_at = transaction_timestamp() WHERE candidate_id = 'candidate_001';",
            "UPDATE app.jobs SET is_deleted = true, updated_at = transaction_timestamp() "
            "WHERE job_id = 'job_001';",
            "COMMIT;",
        ]
    )
    return "\n".join(sql) + "\n"


def driver_requirements():
    pinned = dict(
        line.split("==", 1)
        for line in (ROOT / "requirements.lock").read_text().splitlines()
        if line and not line.startswith("#")
    )
    return "".join(f"{name}=={pinned[name]}\n" for name in sorted(DRIVER_PACKAGES))


def add_text(archive, path, contents):
    data = contents.encode()
    entry = tarfile.TarInfo(f"{ARCHIVE_ROOT}/{path}")
    entry.size = len(data)
    entry.mode = 0o644
    archive.addfile(entry, io.BytesIO(data))


def build(output):
    paths = [
        *FILES,
        *(str(path.relative_to(ROOT)) for path in sorted((ROOT / "common").glob("*.py"))),
        *(
            str(path.relative_to(ROOT))
            for path in sorted((ROOT / "contracts/schemas").glob("*.schema.json"))
        ),
        *(
            str(path.relative_to(ROOT))
            for stage in ("ingest", "features", "match", "publish")
            for path in sorted((ROOT / "stages" / stage).rglob("*.py"))
            if "tests" not in path.relative_to(ROOT / "stages" / stage).parts
        ),
    ]
    paths.extend(str(path.relative_to(ROOT)) for path in sorted((ROOT / "analysis").glob("*.py")))
    for path in paths:
        source = ROOT / path
        if not source.is_file() or source.is_symlink() or not source.resolve().is_relative_to(ROOT):
            raise ValueError(f"Expected a regular project file: {path}")
    generated = {
        "source-init.sql": source_sql(),
        "source-delta.sql": delta_sql(),
        "requirements-dataproc-driver.txt": driver_requirements(),
        "requirements-dataproc-compute.txt": (ROOT / "requirements.lock").read_text(),
    }
    for entity, _, count in SOURCES:
        path = f"data/fixtures/app_{entity}.jsonl"
        # The deployed cleanup tool also recognizes the prior 4/3-row smoke archive.
        rows = (ROOT / path).read_text().splitlines()[: count + 2]
        generated[path] = "\n".join(rows) + "\n"
    with tarfile.open(output, "x:gz") as archive:
        for path in paths:
            archive.add(ROOT / path, arcname=f"{ARCHIVE_ROOT}/{path}", recursive=False)
        for path, contents in generated.items():
            add_text(archive, path, contents)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    build(args.output)
    print(args.output.resolve())


if __name__ == "__main__":
    main()
