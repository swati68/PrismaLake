"""Load or validate a prepared Djinni PostgreSQL baseline in bounded COPY batches."""

import argparse
import csv
import hashlib
import json
from getpass import getpass
from pathlib import Path

from psycopg import sql
from psycopg.rows import dict_row

from common.config import load_config, table_name
from common.contracts import schema, utc
from common.jdbc import connect
from scripts.package_dataproc import SOURCES, smoke_fixture_rows

TABLES = ("app.candidates", "app.jobs")


def load_connection(config, loader_user):
    if loader_user is None:
        return connect(config, "bootstrap" if config["environment"] == "local" else "source")
    settings = dict(
        config["postgres"]["source"], user=loader_user, password=getpass("Loader password: ")
    )
    return connect({"postgres": {"source": settings}})


def qualified(config, logical):
    return sql.Identifier(*table_name(config, logical).split("."))


def csv_batches(stream, columns, batch_size):
    """Retain raw quoting for PostgreSQL's NULL versus empty-string distinction."""
    lines = []

    def physical_lines():
        for line in stream:
            lines.append(line)
            yield line

    reader = csv.reader(physical_lines(), strict=True)
    if next(reader, None) != columns:
        raise ValueError("CSV header does not match the frozen contract")
    lines.clear()
    count = 0
    for row in reader:
        if len(row) != len(columns):
            raise ValueError("CSV record width does not match the frozen contract")
        count += 1
        if count == batch_size:
            yield "".join(lines), count
            lines.clear()
            count = 0
    if count:
        yield "".join(lines), count


def load_source_rows(connection, target, definition, path, expected, stamp, batch_size, validate):
    columns = list(definition["properties"])
    names = sql.SQL(", ").join(map(sql.Identifier, columns))
    (id_name,) = definition["x-primary-key"]
    key = sql.Identifier(id_name)
    target_fields, stage_fields = (
        sql.SQL(", ").join(sql.Identifier(alias, name) for name in columns) for alias in ("t", "s")
    )
    connection.execute(
        sql.SQL("CREATE TEMP TABLE djinni_batch (LIKE {}) ON COMMIT DROP").format(target)
    )
    connection.execute(
        sql.SQL("CREATE TEMP TABLE djinni_seen ({} text PRIMARY KEY) ON COMMIT DROP").format(key)
    )
    copy_command = sql.SQL("COPY djinni_batch ({}) FROM STDIN WITH (FORMAT csv)").format(names)
    inserted = scanned = 0
    with path.open(encoding="utf-8", newline="") as stream, connection.cursor() as cursor:
        for blob, size in csv_batches(stream, columns, batch_size):
            cursor.execute("TRUNCATE djinni_batch")
            with cursor.copy(copy_command) as copy:
                copy.write(blob)
            if cursor.execute(
                sql.SQL(
                    "SELECT EXISTS (SELECT FROM djinni_batch WHERE {} IS NULL OR btrim({}) = '' "
                    "OR updated_at IS DISTINCT FROM %s OR is_deleted IS DISTINCT FROM false)"
                ).format(key, key),
                (stamp,),
            ).fetchone()[0]:
                raise ValueError(f"{path.name}: invalid ID or baseline metadata")
            cursor.execute(
                sql.SQL("INSERT INTO djinni_seen SELECT {} FROM djinni_batch").format(key)
            )
            if cursor.execute(
                sql.SQL(
                    "SELECT EXISTS (SELECT FROM djinni_batch AS s JOIN {} AS t USING ({}) "
                    "WHERE ROW({}) IS DISTINCT FROM ROW({}))"
                ).format(target, key, target_fields, stage_fields)
            ).fetchone()[0]:
                raise ValueError(
                    f"{path.name}: existing source row differs from the prepared baseline"
                )
            if not validate:
                cursor.execute(
                    sql.SQL(
                        "INSERT INTO {} ({}) SELECT {} FROM djinni_batch AS s "
                        "WHERE NOT EXISTS (SELECT FROM {} AS t WHERE t.{} = s.{})"
                    ).format(target, names, stage_fields, target, key, key)
                )
                inserted += cursor.rowcount
            scanned += size
    matched = connection.execute(
        sql.SQL("SELECT count(*) FROM djinni_seen AS s JOIN {} AS t USING ({})").format(target, key)
    ).fetchone()[0]
    if scanned != expected or matched != scanned:
        raise ValueError(
            f"{path.name}: expected {expected} rows, scanned {scanned}, matched {matched}"
        )
    connection.execute("DROP TABLE djinni_batch, djinni_seen")
    return {"validated": matched, "inserted": inserted, "unchanged": matched - inserted}


def load_dataset(connection, config, directory, mode, batch_size, *, validate=False):
    report = json.loads((directory / "report.json").read_text())
    if report["mode"] != mode:
        raise ValueError(f"Prepared data mode is {report['mode']}, expected {mode}")
    stamp = utc(report["simulated_updated_at"])
    results = {}
    with connection.transaction():
        connection.execute("SET LOCAL lock_timeout = '5s'")
        connection.execute("SET LOCAL row_security = off")
        targets = [qualified(config, logical) for logical in TABLES]
        lock = sql.SQL("SHARE" if validate else "SHARE ROW EXCLUSIVE")
        connection.execute(
            sql.SQL("LOCK TABLE {} IN {} MODE").format(sql.SQL(", ").join(targets), lock)
        )
        for logical, target in zip(TABLES, targets, strict=True):
            path = directory / f"{logical.split('.')[1]}.csv"
            results[logical] = load_source_rows(
                connection,
                target,
                schema(logical),
                path,
                report["tables"][logical]["final_rows"],
                stamp,
                batch_size,
                validate,
            )
    return results


def capacity(connection, config):
    database_size = connection.execute("SELECT pg_database_size(current_database())").fetchone()[0]
    table_sizes = {}
    for logical in TABLES:
        name = qualified(config, logical).as_string(connection)
        table_sizes[logical] = connection.execute(
            "SELECT pg_total_relation_size(to_regclass(%s))", (name,)
        ).fetchone()[0]
    return {"database_bytes": database_size, "source_relation_bytes": table_sizes}


def smoke_matches(connection, config):
    """Identify exact current or prior smoke-archive cohorts, including their delta."""
    current_counts = {entity: count for entity, _, count in SOURCES}
    old_counts = {"candidates": 4, "jobs": 3}
    current = {}
    baseline = {}
    with connection.cursor(row_factory=dict_row) as cursor:
        for entity, key, _ in SOURCES:
            logical = f"app.{entity}"
            expected = smoke_fixture_rows(entity, old_counts[entity])
            baseline[entity] = [{**row, "updated_at": utc(row["updated_at"])} for row in expected]
            columns = sql.SQL(", ").join(map(sql.Identifier, schema(logical)["properties"]))
            current[entity] = cursor.execute(
                sql.SQL("SELECT {} FROM {} WHERE {} = ANY(%s) ORDER BY {}").format(
                    columns,
                    qualified(config, logical),
                    sql.Identifier(key),
                    sql.Identifier(key),
                ),
                ([row[key] for row in expected],),
            ).fetchall()
    if not any(current.values()):
        return "absent", {}
    for counts in (current_counts, old_counts):
        expected = {entity: rows[: counts[entity]] for entity, rows in baseline.items()}
        if current == expected:
            return "initial", current
        if not all(len(current[entity]) == counts[entity] for entity in expected):
            continue
        update_time = current["candidates"][0]["updated_at"]
        if update_time <= expected["candidates"][0]["updated_at"]:
            continue
        expected["candidates"][0] = {
            **expected["candidates"][0],
            "title": "Dataproc smoke updated",
            "updated_at": update_time,
        }
        expected["jobs"][0] = {
            **expected["jobs"][0],
            "is_deleted": True,
            "updated_at": update_time,
        }
        if current == expected:
            return "delta", current
    raise ValueError(
        "Rows at smoke IDs do not form an exact known smoke cohort; nothing was deleted"
    )


def smoke_cleanup(connection, config, confirmation=None):
    with connection.transaction():
        connection.execute("SET LOCAL lock_timeout = '5s'")
        connection.execute("SET LOCAL row_security = off")
        if confirmation is not None:
            targets = sql.SQL(", ").join(qualified(config, logical) for logical in TABLES)
            connection.execute(sql.SQL("LOCK TABLE {} IN SHARE ROW EXCLUSIVE MODE").format(targets))
        state, matches = smoke_matches(connection, config)
        source = config["postgres"]["source"]
        identity = [
            source["host"],
            source["port"],
            source["database"],
            source["user"],
            [table_name(config, logical) for logical in TABLES],
            matches,
        ]
        token = hashlib.sha256(
            json.dumps(identity, sort_keys=True, default=str).encode()
        ).hexdigest()
        ids = {
            f"app.{entity}": [row[key] for row in matches.get(entity, [])]
            for entity, key, _ in SOURCES
        }
        if confirmation is not None:
            if not matches or token != confirmation:
                raise ValueError("Confirmation does not match the current target and smoke rows")
            for entity, key, _ in SOURCES:
                logical = f"app.{entity}"
                target = qualified(config, logical)
                name = target.as_string(connection)
                unsafe = connection.execute(
                    """
                    SELECT EXISTS (SELECT FROM pg_constraint
                        WHERE confrelid = %s::regclass AND confdeltype IN ('c', 'n', 'd'))
                    OR EXISTS (SELECT FROM pg_trigger WHERE tgrelid = %s::regclass
                        AND NOT tgisinternal AND tgenabled <> 'D' AND (tgtype & 8) <> 0)
                    OR EXISTS (SELECT FROM pg_rewrite
                        WHERE ev_class = %s::regclass AND ev_type = '4' AND ev_enabled <> 'D')
                    """,
                    (name, name, name),
                ).fetchone()[0]
                if unsafe:
                    raise ValueError(f"{logical} has delete side effects; nothing was deleted")
                deleted = connection.execute(
                    sql.SQL("DELETE FROM ONLY {} WHERE {} = ANY(%s)").format(
                        target,
                        sql.Identifier(key),
                    ),
                    (ids[logical],),
                ).rowcount
                if deleted != len(ids[logical]):
                    raise ValueError(f"{logical}: unexpected delete count; nothing was deleted")
    return {
        "state": state,
        "matched_ids": ids,
        "confirmation": token if matches else None,
        "deleted": confirmation is not None,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--loader-user", help="Override source login and prompt for its password")
    commands = parser.add_subparsers(dest="command", required=True)
    for command in ("load", "validate"):
        operation = commands.add_parser(command)
        operation.add_argument("--input", type=Path, required=True)
        operation.add_argument("--mode", choices=("sample", "full"), required=True)
        operation.add_argument("--batch-size", type=int, default=2000)
    commands.add_parser("capacity")
    commands.add_parser("smoke-preview")
    commands.add_parser("smoke-delete").add_argument("--confirm-token", required=True)
    args = parser.parse_args()
    config = load_config(args.config)
    if args.command in {"load", "validate"} and args.batch_size < 1:
        parser.error("Batch size must be positive")
    if (
        args.command in {"load", "validate", "smoke-delete"}
        and config["environment"] != "local"
        and not args.loader_user
    ):
        parser.error("Remote loading, validation and deletion require an authorized --loader-user")
    with load_connection(config, args.loader_user) as connection:
        if args.command == "capacity":
            result = capacity(connection, config)
        elif args.command.startswith("smoke-"):
            result = smoke_cleanup(connection, config, getattr(args, "confirm_token", None))
        else:
            result = load_dataset(
                connection,
                config,
                args.input,
                args.mode,
                args.batch_size,
                validate=args.command == "validate",
            )
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
