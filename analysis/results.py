"""Write one run's analysis rows to PostgreSQL in one transaction (ADR 5 D1, D2).

Every table's rows are bounded by proxy groups, matchers and ranks, so they are
written from the driver: a lock on the run, delete the run's rows, insert the
new ones, commit. Readers see the old set or the new set, never a mix.
"""

from __future__ import annotations

from psycopg import sql

from common.config import table_name
from common.contracts import schema, validate_rows
from common.jdbc import connect

ANALYSIS_TABLES = tuple(
    f"prismalake.analysis_{name}"
    for name in (
        "runs",
        "information_loss",
        "loss_histogram",
        "visibility",
        "matcher_shift",
        "score_range_overlap",
        "experience_by_english",
        "suppressed_groups",
        "stage_timings",
    )
)


def write_results(config: dict, run_id: str, results: dict[str, list[dict]]) -> int:
    """Replace the run's rows in every analysis table; return the number of rows written."""
    _check_results(run_id, results)
    with connect(config, "serving") as connection, connection.transaction():
        connection.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (f"analysis:{run_id}",))
        for logical in ANALYSIS_TABLES:
            _delete_run(connection, config, logical, run_id)
        for logical in ANALYSIS_TABLES:
            _insert_rows(connection, config, logical, results[logical])
    return sum(len(rows) for rows in results.values())


def _check_results(run_id: str, results: dict[str, list[dict]]) -> None:
    missing = sorted(set(ANALYSIS_TABLES) - set(results))
    unexpected = sorted(set(results) - set(ANALYSIS_TABLES))
    if missing or unexpected:
        raise ValueError(
            f"Analysis results must hold exactly the analysis tables; "
            f"missing {missing}, unexpected {unexpected}"
        )
    for logical, rows in results.items():
        validate_rows(logical, rows)
        foreign = {row["run_id"] for row in rows} - {run_id}
        if foreign:
            raise ValueError(f"{logical} has rows of runs {sorted(foreign)}, expected {run_id}")


def _identifier(config: dict, logical: str) -> sql.Identifier:
    return sql.Identifier(*table_name(config, logical).split("."))


def _delete_run(connection, config: dict, logical: str, run_id: str) -> None:
    connection.execute(
        sql.SQL("DELETE FROM {} WHERE run_id = %s").format(_identifier(config, logical)),
        (run_id,),
    )


def _insert_rows(connection, config: dict, logical: str, rows: list[dict]) -> None:
    if not rows:
        return
    columns = list(schema(logical)["properties"])
    statement = sql.SQL("INSERT INTO {} ({}) VALUES ({})").format(
        _identifier(config, logical),
        sql.SQL(", ").join(map(sql.Identifier, columns)),
        sql.SQL(", ").join(sql.Placeholder() * len(columns)),
    )
    with connection.cursor() as cursor:
        cursor.executemany(statement, [tuple(row[name] for name in columns) for row in rows])
