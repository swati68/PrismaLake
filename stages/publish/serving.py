"""PostgreSQL side of publication: staging (ADR 1 D1, D7) and the locked swap (D2).

All SQL is parameterized; table identifiers come from config.
"""

from __future__ import annotations

from psycopg import sql

from common.config import identifier, table_name
from common.digest import MATCH_COLUMNS
from common.jdbc import connect, jdbc_options
from stages.publish.core import PublicationDecision, decide_publication

STAGING_SUFFIX = "_staging"
_POSTGRES_NAME_LIMIT = 63  # PostgreSQL 16 NAMEDATALEN - 1; longer names are truncated


class StagedRowCountError(RuntimeError):
    """Staging held a different number of rows than the audit counted; the swap rolled back."""

    def __init__(self, run_id: str, staged: int, audited: int):
        super().__init__(
            f"Run {run_id}: {staged} staged rows reached the swap, the audit counted {audited}; "
            "another attempt may have changed staging. Nothing was published"
        )


def staging_table_name(config: dict) -> str:
    """Name the staging table after the configured serving table, in the same schema.

    The app never reads it (ADR 1 D1).
    """
    name = identifier(table_name(config, "prismalake.matches") + STAGING_SUFFIX)
    parts = name.split(".")
    if len(parts) > 2:
        raise ValueError("The serving table name must be <schema>.<table> or <table>")
    if len(parts[-1]) > _POSTGRES_NAME_LIMIT:
        raise ValueError("The staging table name exceeds PostgreSQL's 63-character limit")
    return name


def read_published_digest(config: dict, run_id: str) -> str | None:
    """Return the ledger digest of a published run, or None if it is not published."""
    with connect(config, "serving") as connection:
        return _fetch_published_digest(connection, config, run_id)


def prepare_staging(config: dict, run_id: str) -> None:
    """Create the staging table if needed and delete the run's leftover staged rows."""
    matches = _identifier(table_name(config, "prismalake.matches"))
    with connect(config, "serving") as connection:
        connection.execute(
            sql.SQL("CREATE TABLE IF NOT EXISTS {} (LIKE {} INCLUDING DEFAULTS)").format(
                _identifier(staging_table_name(config)), matches
            )
        )
        _delete_staged_rows(connection, config, run_id)


def stage_rows(matches, config: dict) -> None:
    """Append the audited rows to staging over Spark JDBC, from the executors."""
    (
        matches.select(*MATCH_COLUMNS)
        .write.format("jdbc")
        .options(**jdbc_options(config, "serving"), dbtable=_quoted(staging_table_name(config)))
        .mode("append")
        .save()
    )


def publish_staged_rows(
    config: dict, run_id: str, *, input_snapshot_id: int | None, row_count: int, digest: str
) -> tuple[PublicationDecision, int]:
    """Swap the run's staged rows into serving in one transaction.

    Returns the decision taken under the lock and the number of rows inserted. A
    published or conflicting run only loses its staged rows; nothing else changes.
    """
    matches = _identifier(table_name(config, "prismalake.matches"))
    with connect(config, "serving") as connection, connection.transaction():
        # ADR 1 D2, corrected: the writer lacks UPDATE/DELETE/TRUNCATE on the ledger, which
        # PostgreSQL 16 requires for this mode, so publishers serialize on the serving table.
        connection.execute(sql.SQL("LOCK TABLE {} IN SHARE ROW EXCLUSIVE MODE").format(matches))
        decision = decide_publication(_fetch_published_digest(connection, config, run_id), digest)
        inserted = 0
        if decision is PublicationDecision.PUBLISH:
            inserted = _insert_staged_rows(connection, config, matches, run_id)
            if inserted != row_count:
                raise StagedRowCountError(run_id, inserted, row_count)
            _insert_ledger_row(connection, config, run_id, input_snapshot_id, row_count, digest)
        _delete_staged_rows(connection, config, run_id)
    return decision, inserted


def _fetch_published_digest(connection, config: dict, run_id: str) -> str | None:
    row = connection.execute(
        sql.SQL("SELECT content_sha256 FROM {} WHERE run_id = %s").format(
            _identifier(table_name(config, "prismalake.published_runs"))
        ),
        (run_id,),
    ).fetchone()
    return None if row is None else row[0]


def _insert_staged_rows(connection, config: dict, matches, run_id: str) -> int:
    columns = sql.SQL(", ").join(map(sql.Identifier, MATCH_COLUMNS))
    cursor = connection.execute(
        sql.SQL("INSERT INTO {} ({}) SELECT {} FROM {} WHERE run_id = %s").format(
            matches, columns, columns, _identifier(staging_table_name(config))
        ),
        (run_id,),
    )
    return cursor.rowcount


def _insert_ledger_row(
    connection, config, run_id: str, input_snapshot_id, row_count: int, digest: str
) -> None:
    # clock_timestamp(), not now(): the time after the lock, not the transaction start.
    connection.execute(
        sql.SQL(
            "INSERT INTO {} (run_id, published_at, input_snapshot_id, row_count, content_sha256) "
            "VALUES (%s, clock_timestamp(), %s, %s, %s)"
        ).format(_identifier(table_name(config, "prismalake.published_runs"))),
        (run_id, input_snapshot_id, row_count, digest),
    )


def _delete_staged_rows(connection, config: dict, run_id: str) -> None:
    connection.execute(
        sql.SQL("DELETE FROM {} WHERE run_id = %s").format(_identifier(staging_table_name(config))),
        (run_id,),
    )


def _identifier(qualified_name: str) -> sql.Identifier:
    return sql.Identifier(*qualified_name.split("."))


def _quoted(qualified_name: str) -> str:
    # Quoted like sql.Identifier, so JDBC and psycopg name the same table.
    return ".".join(f'"{part}"' for part in identifier(qualified_name).split("."))
