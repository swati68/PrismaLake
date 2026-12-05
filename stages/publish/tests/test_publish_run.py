import threading
import uuid

import psycopg
import pytest
from psycopg import sql
from pyspark.sql import functions as sf

from common.config import table_name
from common.contracts import schema, spark_rows, spark_schema, utc
from common.digest import compute_run_digest_from_rows
from common.jdbc import connect
from common.tables import current_snapshot_id, read_table
from stages.publish import run as publish_module
from stages.publish.core import AuditFailedError, ConflictingDigestError, PublicationDecision
from stages.publish.run import publish_run
from stages.publish.serving import (
    StagedRowCountError,
    discard_staged_attempt,
    prepare_staging,
    publish_staged_rows,
    stage_rows,
    staging_table_name,
)

pytestmark = pytest.mark.integration

COLUMNS = list(schema("prismalake.matches")["properties"])
COLUMN_LIST = sql.SQL(", ").join(map(sql.Identifier, COLUMNS))


def serving_table(config, logical: str) -> sql.Identifier:
    return sql.Identifier(*table_name(config, logical).split("."))


def staging_table(config) -> sql.Identifier:
    return sql.Identifier(*staging_table_name(config).split("."))


def as_served(rows: list[dict]) -> list[tuple]:
    ordered = sorted(rows, key=lambda row: (row["job_id"], row["rank"]))
    return [
        tuple(utc(row[name]) if name == "computed_at" else row[name] for name in COLUMNS)
        for row in ordered
    ]


def fetch_served_rows(config, run_id: str) -> list[tuple]:
    with connect(config, "serving") as connection:
        return connection.execute(
            sql.SQL("SELECT {} FROM {} WHERE run_id = %s ORDER BY job_id, rank").format(
                COLUMN_LIST, serving_table(config, "prismalake.matches")
            ),
            (run_id,),
        ).fetchall()


def fetch_latest_run_ids(config) -> set[str]:
    with connect(config, "serving") as connection:
        rows = connection.execute(
            sql.SQL("SELECT DISTINCT run_id FROM {}").format(
                serving_table(config, "prismalake.latest_matches")
            )
        )
        return {row[0] for row in rows.fetchall()}


def fetch_ledger_row(config, run_id: str):
    with connect(config, "serving") as connection:
        return connection.execute(
            sql.SQL(
                "SELECT run_id, published_at, input_snapshot_id, row_count, content_sha256 "
                "FROM {} WHERE run_id = %s"
            ).format(serving_table(config, "prismalake.published_runs")),
            (run_id,),
        ).fetchone()


def count_staged_rows(config, run_id: str) -> int:
    with connect(config, "serving") as connection:
        return connection.execute(
            sql.SQL("SELECT count(*) FROM {} WHERE run_id = %s").format(staging_table(config)),
            (run_id,),
        ).fetchone()[0]


def fetch_publish_events(spark, config, run_id: str) -> list:
    manifest = read_table(spark, config, "lake.run_manifest")
    return (
        manifest.where((sf.col("run_id") == run_id) & (sf.col("stage") == "publish"))
        .orderBy("started_at")
        .collect()
    )


@pytest.fixture
def published_run(spark, config, new_run_id, build_matches, write_lake_matches):
    """A run of the fixture's matches (all three matchers), already published."""
    run_id = new_run_id()
    rows = build_matches(run_id)
    write_lake_matches(rows)
    outcome = publish_run(spark, config, run_id)
    return run_id, [row for row in rows if row["matcher"] == "lsh"], outcome


def test_publish_serves_every_column_of_the_lsh_rows_only(config, published_run):
    run_id, lsh_rows, outcome = published_run
    assert outcome.decision is PublicationDecision.PUBLISH
    assert outcome.rows_in == outcome.rows_out == len(lsh_rows) == 225
    assert fetch_served_rows(config, run_id) == as_served(lsh_rows)


def test_publish_records_the_ledger_and_switches_latest_matches(spark, config, published_run):
    run_id, lsh_rows, outcome = published_run
    ledger = fetch_ledger_row(config, run_id)
    assert ledger[2:] == (
        outcome.input_snapshot_id,
        len(lsh_rows),
        compute_run_digest_from_rows(lsh_rows),
    )
    assert fetch_latest_run_ids(config) == {run_id}
    assert count_staged_rows(config, run_id) == 0


def test_publish_appends_a_manifest_event(spark, config, published_run):
    run_id, lsh_rows, outcome = published_run
    [event] = fetch_publish_events(spark, config, run_id)
    assert event.status == "SUCCEEDED"
    assert event.matcher is None
    assert event.input_snapshot_id == outcome.input_snapshot_id
    assert event.input_snapshot_id == current_snapshot_id(spark, config, "lake.matches")
    assert (event.rows_in, event.rows_out) == (len(lsh_rows), len(lsh_rows))
    assert event.finished_at >= event.started_at


def test_same_digest_rerun_is_a_no_op(spark, config, published_run):
    run_id, lsh_rows, _ = published_run
    ledger_before = fetch_ledger_row(config, run_id)
    outcome = publish_run(spark, config, run_id)
    assert outcome.decision is PublicationDecision.ALREADY_PUBLISHED
    assert outcome.rows_out == 0
    assert fetch_ledger_row(config, run_id) == ledger_before
    assert fetch_served_rows(config, run_id) == as_served(lsh_rows)
    events = fetch_publish_events(spark, config, run_id)
    assert [(e.status, e.rows_in, e.rows_out) for e in events][-1] == (
        "SUCCEEDED",
        len(lsh_rows),
        0,
    )


def test_conflicting_digest_is_rejected(spark, config, published_run, replace_lake_run):
    run_id, lsh_rows, _ = published_run
    ledger_before = fetch_ledger_row(config, run_id)
    changed = [{**lsh_rows[0], "skill_score": 0.123}, *lsh_rows[1:]]
    replace_lake_run(run_id, changed)
    with pytest.raises(ConflictingDigestError):
        publish_run(spark, config, run_id)
    assert fetch_ledger_row(config, run_id) == ledger_before
    assert fetch_served_rows(config, run_id) == as_served(lsh_rows)
    assert fetch_publish_events(spark, config, run_id)[-1].status == "FAILED"


def test_crashed_attempt_rows_are_not_published_and_are_removed(
    spark, config, new_run_id, build_matches, write_lake_matches
):
    run_id = new_run_id()
    rows = build_matches(run_id, matchers=("lsh",))
    stale = [{**row, "candidate_id": f"stale_{index}"} for index, row in enumerate(rows[:3])]
    prepare_staging(config)
    insert_staged_rows(config, stale, new_attempt_id())
    write_lake_matches(rows)
    publish_run(spark, config, run_id)
    assert fetch_served_rows(config, run_id) == as_served(rows)
    assert count_staged_rows(config, run_id) == 0


@pytest.mark.parametrize(
    "candidate_id", ["candidate_020", "candidate_unknown"], ids=["soft-deleted", "unknown"]
)
def test_deleted_or_unknown_entity_fails_the_audit(
    spark, config, new_run_id, build_matches, write_lake_matches, candidate_id
):
    run_id = new_run_id()
    rows = build_matches(run_id, matchers=("lsh",))
    rows[-1] = {**rows[-1], "candidate_id": candidate_id}
    write_lake_matches(rows)
    with pytest.raises(AuditFailedError, match="unknown_or_deleted_entities"):
        publish_run(spark, config, run_id)
    assert_nothing_published(spark, config, run_id, rows_in=len(rows))


def test_run_without_lsh_rows_fails_the_audit(
    spark, config, new_run_id, build_matches, write_lake_matches
):
    run_id = new_run_id()
    write_lake_matches(build_matches(run_id, matchers=("keyword", "exact")))
    with pytest.raises(AuditFailedError, match="empty_run"):
        publish_run(spark, config, run_id)
    assert_nothing_published(spark, config, run_id, rows_in=0)


def test_failed_swap_rolls_back_and_keeps_the_previous_run_latest(
    config, published_run, new_run_id, build_matches
):
    previous_run_id, _, _ = published_run
    run_id = new_run_id()
    rows = build_matches(run_id, matchers=("lsh",))
    invalid = [*rows[:-1], {**rows[-1], "rank": 99}]  # violates the serving CHECK on rank
    attempt_id = new_attempt_id()
    prepare_staging(config)
    insert_staged_rows(config, invalid, attempt_id)
    with pytest.raises(psycopg.errors.CheckViolation):
        publish_staged_rows(
            config,
            run_id,
            attempt_id=attempt_id,
            input_snapshot_id=None,
            row_count=len(rows),
            digest="c" * 64,
        )
    assert_swap_left_no_trace(config, run_id, previous_run_id)


def test_swap_rejects_a_staged_row_count_below_the_audit(
    spark, config, published_run, new_run_id, build_matches
):
    previous_run_id, _, _ = published_run
    run_id = new_run_id()
    rows = build_matches(run_id, matchers=("lsh",))
    attempt_id = new_attempt_id()
    prepare_staging(config)
    stage_rows(as_frame(spark, rows), config, attempt_id)
    delete_part_of_attempt(config, attempt_id)  # a partial JDBC write
    with pytest.raises(StagedRowCountError):
        publish_staged_rows(
            config,
            run_id,
            attempt_id=attempt_id,
            input_snapshot_id=None,
            row_count=len(rows),
            digest="d" * 64,
        )
    assert_swap_left_no_trace(config, run_id, previous_run_id)


def test_failed_publish_discards_its_own_staged_rows(
    spark, config, published_run, new_run_id, build_matches, write_lake_matches, monkeypatch
):
    previous_run_id, _, _ = published_run
    run_id = new_run_id()
    rows = build_matches(run_id, matchers=("lsh",))
    write_lake_matches(rows)
    other_attempt_id = new_attempt_id()
    insert_staged_rows(config, rows[:2], other_attempt_id)

    def stage_partially(matches, stage_config, attempt_id):
        stage_rows(matches, stage_config, attempt_id)
        delete_part_of_attempt(stage_config, attempt_id)

    monkeypatch.setattr(publish_module, "stage_rows", stage_partially)
    with pytest.raises(StagedRowCountError):
        publish_run(spark, config, run_id)
    assert_swap_left_no_trace(config, run_id, previous_run_id)
    assert count_staged_rows(config, run_id) == 2  # only the other attempt's rows remain
    discard_staged_attempt(config, other_attempt_id)
    assert count_staged_rows(config, run_id) == 0


def test_overlapping_attempts_publish_only_their_own_rows(spark, config, new_run_id, build_matches):
    run_id = new_run_id()
    rows_a = build_matches(run_id, matchers=("lsh",))
    rows_b = [{**row, "skill_score": 0.123} for row in rows_a]  # same count, other content
    attempt_a, attempt_b = new_attempt_id(), new_attempt_id()
    prepare_staging(config)
    stage_rows(as_frame(spark, rows_a), config, attempt_a)
    stage_rows(as_frame(spark, rows_b), config, attempt_b)
    digest_a = compute_run_digest_from_rows(rows_a)
    result_a = publish_staged_rows(
        config,
        run_id,
        attempt_id=attempt_a,
        input_snapshot_id=None,
        row_count=len(rows_a),
        digest=digest_a,
    )
    assert result_a == (PublicationDecision.PUBLISH, len(rows_a))
    assert fetch_served_rows(config, run_id) == as_served(rows_a)
    assert fetch_ledger_row(config, run_id)[4] == digest_a
    assert count_staged_rows(config, run_id) == 0
    result_b = publish_staged_rows(
        config,
        run_id,
        attempt_id=attempt_b,
        input_snapshot_id=None,
        row_count=len(rows_b),
        digest=compute_run_digest_from_rows(rows_b),
    )
    assert result_b == (PublicationDecision.CONFLICTING_DIGEST, 0)
    assert fetch_served_rows(config, run_id) == as_served(rows_a)
    assert count_staged_rows(config, run_id) == 0


@pytest.mark.parametrize(
    ("changed_score", "decision"),
    [
        (None, PublicationDecision.ALREADY_PUBLISHED),
        (0.123, PublicationDecision.CONFLICTING_DIGEST),
    ],
    ids=["same rows", "other rows"],
)
def test_attempt_staged_after_publication_removes_every_staged_row_of_the_run(
    spark, config, published_run, changed_score, decision
):
    run_id, lsh_rows, _ = published_run
    rows_b = [
        row if changed_score is None else {**row, "skill_score": changed_score} for row in lsh_rows
    ]
    attempt_b = new_attempt_id()
    insert_staged_rows(config, lsh_rows[:3], new_attempt_id())  # a stuck attempt's rows
    stage_rows(as_frame(spark, rows_b), config, attempt_b)
    result = publish_staged_rows(
        config,
        run_id,
        attempt_id=attempt_b,
        input_snapshot_id=None,
        row_count=len(rows_b),
        digest=compute_run_digest_from_rows(rows_b),
    )
    assert result == (decision, 0)
    assert fetch_served_rows(config, run_id) == as_served(lsh_rows)
    assert count_staged_rows(config, run_id) == 0


def test_failed_cleanup_keeps_the_original_error_and_notes_the_cleanup_failure(
    spark, config, new_run_id, build_matches, write_lake_matches, monkeypatch
):
    run_id = new_run_id()
    rows = build_matches(run_id, matchers=("lsh",))
    write_lake_matches(rows)

    def stage_partially(matches, stage_config, attempt_id):
        stage_rows(matches, stage_config, attempt_id)
        delete_part_of_attempt(stage_config, attempt_id)

    def fail_to_discard(discard_config, attempt_id):
        raise psycopg.OperationalError("connection lost")

    monkeypatch.setattr(publish_module, "stage_rows", stage_partially)
    monkeypatch.setattr(publish_module, "discard_staged_attempt", fail_to_discard)
    with pytest.raises(StagedRowCountError) as raised:
        publish_run(spark, config, run_id)
    [note] = raised.value.__notes__
    assert "also failed" in note
    assert "connection lost" in note


def test_prepare_staging_does_not_lock_staging_when_attempt_id_exists(config):
    prepare_staging(config)
    finished = threading.Event()
    with connect(config, "serving") as connection, connection.transaction():
        # Another attempt's JDBC append holds this lock; an ALTER would wait for it.
        connection.execute(
            sql.SQL("LOCK TABLE {} IN ROW EXCLUSIVE MODE").format(staging_table(config))
        )
        worker = threading.Thread(target=lambda: (prepare_staging(config), finished.set()))
        worker.start()
        worker.join(timeout=10)
        is_finished_under_lock = finished.is_set()
    worker.join()
    assert is_finished_under_lock


def test_prepare_staging_adds_attempt_id_to_an_old_layout_table(config):
    prepare_staging(config)
    with connect(config, "serving") as connection:
        # The publisher owns staging, so it can restore the layout from before attempt_id.
        connection.execute(
            sql.SQL("ALTER TABLE {} DROP COLUMN attempt_id").format(staging_table(config))
        )
    assert "attempt_id" not in fetch_staging_columns(config)
    prepare_staging(config)
    assert "attempt_id" in fetch_staging_columns(config)


def test_swap_runs_with_the_serving_writer_privileges(config, new_run_id, build_matches):
    with connect(config, "serving") as connection:
        assert connection.execute("SELECT current_user").fetchone()[0] == "prismalake_writer"
        # Why the lock is on prismalake.matches: the writer cannot lock the ledger this strongly.
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            connection.execute(
                sql.SQL("LOCK TABLE {} IN SHARE ROW EXCLUSIVE MODE").format(
                    serving_table(config, "prismalake.published_runs")
                )
            )
    run_id = new_run_id()
    rows = build_matches(run_id, matchers=("lsh",))
    attempt_id = new_attempt_id()
    prepare_staging(config)
    insert_staged_rows(config, rows, attempt_id)
    decision, inserted = publish_staged_rows(
        config,
        run_id,
        attempt_id=attempt_id,
        input_snapshot_id=None,
        row_count=len(rows),
        digest=compute_run_digest_from_rows(rows),
    )
    assert (decision, inserted) == (PublicationDecision.PUBLISH, len(rows))
    assert fetch_latest_run_ids(config) == {run_id}


@pytest.mark.parametrize(
    ("ledger_digest", "decision"),
    [
        ("e" * 64, PublicationDecision.ALREADY_PUBLISHED),
        ("f" * 64, PublicationDecision.CONFLICTING_DIGEST),
    ],
    ids=["same digest", "different digest"],
)
def test_swap_rechecks_the_ledger_under_the_lock(
    config, new_run_id, build_matches, ledger_digest, decision
):
    run_id = new_run_id()
    rows = build_matches(run_id, matchers=("lsh",))
    attempt_id = new_attempt_id()
    prepare_staging(config)
    insert_staged_rows(config, rows, attempt_id)
    insert_ledger_row(config, run_id, ledger_digest, len(rows))
    ledger_before = fetch_ledger_row(config, run_id)
    result = publish_staged_rows(
        config,
        run_id,
        attempt_id=attempt_id,
        input_snapshot_id=None,
        row_count=len(rows),
        digest="e" * 64,
    )
    assert result == (decision, 0)
    assert fetch_served_rows(config, run_id) == []
    assert count_staged_rows(config, run_id) == 0
    assert fetch_ledger_row(config, run_id) == ledger_before


def assert_nothing_published(spark, config, run_id: str, *, rows_in: int) -> None:
    assert fetch_ledger_row(config, run_id) is None
    assert fetch_served_rows(config, run_id) == []
    [event] = fetch_publish_events(spark, config, run_id)
    assert (event.status, event.rows_in, event.rows_out) == ("FAILED", rows_in, 0)


def assert_swap_left_no_trace(config, run_id: str, previous_run_id: str) -> None:
    assert fetch_ledger_row(config, run_id) is None
    assert fetch_served_rows(config, run_id) == []
    assert fetch_latest_run_ids(config) == {previous_run_id}


def new_attempt_id() -> str:
    return uuid.uuid4().hex


def as_frame(spark, rows: list[dict]):
    return spark.createDataFrame(spark_rows("lake.matches", rows), spark_schema("lake.matches"))


def insert_staged_rows(config, rows: list[dict], attempt_id: str) -> None:
    with connect(config, "serving") as connection:
        with connection.cursor() as cursor:
            cursor.executemany(
                sql.SQL("INSERT INTO {} ({}, attempt_id) VALUES ({})").format(
                    staging_table(config),
                    COLUMN_LIST,
                    sql.SQL(", ").join([sql.Placeholder()] * (len(COLUMNS) + 1)),
                ),
                [(*(row[name] for name in COLUMNS), attempt_id) for row in rows],
            )


def delete_part_of_attempt(config, attempt_id: str) -> None:
    with connect(config, "serving") as connection:
        connection.execute(
            sql.SQL("DELETE FROM {} WHERE attempt_id = %s AND rank > 3").format(
                staging_table(config)
            ),
            (attempt_id,),
        )


def fetch_staging_columns(config) -> set[str]:
    schema_name, table = staging_table_name(config).split(".")
    with connect(config, "serving") as connection:
        rows = connection.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = %s AND table_name = %s",
            (schema_name, table),
        ).fetchall()
    return {row[0] for row in rows}


def insert_ledger_row(config, run_id: str, digest: str, row_count: int) -> None:
    # Bootstrap stands in for an earlier publisher that committed while this one staged.
    with connect(config, "bootstrap") as connection:
        connection.execute(
            sql.SQL(
                "INSERT INTO {} (run_id, published_at, input_snapshot_id, row_count, "
                "content_sha256) VALUES (%s, clock_timestamp(), NULL, %s, %s)"
            ).format(serving_table(config, "prismalake.published_runs")),
            (run_id, row_count, digest),
        )
