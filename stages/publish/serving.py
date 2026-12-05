"""PostgreSQL side of publication: staging (ADR 1 D1, D7) and the locked swap (D2).

All SQL is parameterized; table identifiers are fixed or come from config.
"""

from __future__ import annotations

from psycopg import sql

from common.config import table_name
from common.jdbc import connect, jdbc_options
from stages.publish.core import MATCH_COLUMNS, PublicationDecision, decide_publication

STAGING_TABLE = "prismalake.matches_staging"  # fixed by ADR 1 D1; the app never reads it


class StagedRowCountError(RuntimeError):
    """Staging held a different number of rows than the audit counted; the swap rolled back."""

    def __init__(self, run_id: str, staged: int, audited: int):
        super().__init__(
            f"Run {run_id}: {staged} staged rows reached the swap, the audit counted {audited}; "
            "another attempt may have changed staging. Nothing was published"
        )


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
                _identifier(STAGING_TABLE), matches
            )
        )
        _delete_staged_rows(connection, run_id)


def stage_rows(matches, config: dict) -> None:
    """Append the audited rows to staging over Spark JDBC, from the executors."""
    (
        matches.select(*MATCH_COLUMNS)
        .write.format("jdbc")
        .options(**jdbc_options(config, "serving"), dbtable=STAGING_TABLE)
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
            inserted = _insert_staged_rows(connection, matches, run_id)
            if inserted != row_count:
                raise StagedRowCountError(run_id, inserted, row_count)
            _insert_ledger_row(connection, config, run_id, input_snapshot_id, row_count, digest)
        _delete_staged_rows(connection, run_id)
    return decision, inserted


def _fetch_published_digest(connection, config: dict, run_id: str) -> str | None:
    row = connection.execute(
        sql.SQL("SELECT content_sha256 FROM {} WHERE run_id = %s").format(
            _identifier(table_name(config, "prismalake.published_runs"))
        ),
        (run_id,),
    ).fetchone()
    return None if row is None else row[0]


def _insert_staged_rows(connection, matches, run_id: str) -> int:
    columns = sql.SQL(", ").join(map(sql.Identifier, MATCH_COLUMNS))
    cursor = connection.execute(
        sql.SQL("INSERT INTO {} ({}) SELECT {} FROM {} WHERE run_id = %s").format(
            matches, columns, columns, _identifier(STAGING_TABLE)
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


def _delete_staged_rows(connection, run_id: str) -> None:
    connection.execute(
        sql.SQL("DELETE FROM {} WHERE run_id = %s").format(_identifier(STAGING_TABLE)),
        (run_id,),
    )


def _identifier(qualified_name: str) -> sql.Identifier:
    return sql.Identifier(*qualified_name.split("."))
