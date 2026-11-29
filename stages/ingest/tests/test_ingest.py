import json
import subprocess
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
import yaml
from psycopg import sql
from pyspark.errors import IllegalArgumentException
from pyspark.sql import SparkSession, functions

from common import run_logging
from common.config import ROOT, load_config, table_name
from common.contracts import spark_schema
from common.jdbc import connect
from common.spark import create_spark
from common.tables import current_snapshot_id, initialize_lake, read_table
from scripts.load_fixtures import seed_postgres
from scripts.validate_fixtures import validate_fixtures
from stages.ingest import core

pytestmark = pytest.mark.integration
INITIAL_UPPER = datetime(2026, 11, 18, 12, tzinfo=UTC)
NEXT_UPPER = INITIAL_UPPER + timedelta(seconds=120)


@pytest.fixture
def isolated_sources(tmp_path):
    config = load_config(ROOT / "conf/local.yaml")
    schema = f"ingest_test_{uuid4().hex}"
    config["catalog"]["name"] = schema
    config["catalog"]["warehouse"] = (tmp_path / "warehouse").as_uri()
    config["postgres"]["source"]["jdbc"]["num_partitions"] = 4
    with connect(config, "bootstrap") as connection:
        connection.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        connection.execute(
            sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(
                sql.Identifier(schema), sql.Identifier(config["postgres"]["source"]["user"])
            )
        )
        for entity in ("candidates", "jobs"):
            connection.execute(
                sql.SQL("CREATE TABLE {} (LIKE {} INCLUDING ALL)").format(
                    sql.Identifier(schema, entity), sql.Identifier("app", entity)
                )
            )
            connection.execute(
                sql.SQL("GRANT SELECT ON {} TO {}").format(
                    sql.Identifier(schema, entity),
                    sql.Identifier(config["postgres"]["source"]["user"]),
                )
            )
            config["tables"][f"app.{entity}"] = f"{schema}.{entity}"
    try:
        yield config
    finally:
        with connect(config, "bootstrap") as connection:
            connection.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


@pytest.fixture
def spark(isolated_sources):
    already_running = SparkSession.getActiveSession() is not None
    session = create_spark(isolated_sources, "PrismaLake ingestion tests")
    yield session
    if not already_running:
        session.stop()


def fixture_row(fixtures, entity, index, timestamp, **updates):
    return {**fixtures[f"app.{entity}"][index], "updated_at": timestamp.isoformat(), **updates}


def raw_entities(spark, config, entity, *, snapshot=None):
    frame = read_table(spark, config, f"lake.{entity}", snapshot_id=snapshot)
    assert frame.schema == spark_schema(f"lake.{entity}")
    rows = frame.collect()
    singular = {"candidates": "candidate", "jobs": "job"}[entity]
    records = {row[f"{singular}_id"]: row for row in rows}
    assert len(records) == len(rows)
    return records


def test_incremental_ingestion_and_retry(spark, isolated_sources, monkeypatch):
    config = isolated_sources
    fixtures = validate_fixtures()
    lag = timedelta(seconds=60)
    clock = INITIAL_UPPER + lag
    monkeypatch.setattr(core, "source_time", lambda _: clock)
    first = {
        "app.candidates": [
            fixture_row(fixtures, "candidates", i, INITIAL_UPPER, is_deleted=False)
            for i in range(3)
        ],
        "app.jobs": [
            fixture_row(fixtures, "jobs", 0, INITIAL_UPPER - timedelta(seconds=100)),
            fixture_row(fixtures, "jobs", 1, INITIAL_UPPER + timedelta(microseconds=1)),
        ],
    }
    seed_postgres(config, first)
    core.ingest(spark, config, "initial")
    candidates = raw_entities(spark, config, "candidates")
    jobs = raw_entities(spark, config, "jobs")
    assert set(candidates) == {row["candidate_id"] for row in first["app.candidates"]}
    assert set(jobs) == {first["app.jobs"][0]["job_id"]}
    assert all(row["run_id"] == "initial" for row in candidates.values())
    assert core.read_watermark(spark, config, "app.candidates") == INITIAL_UPPER
    assert core.read_watermark(spark, config, "app.jobs") == INITIAL_UPPER
    first_snapshot = current_snapshot_id(spark, config, "lake.candidates")

    lower = INITIAL_UPPER - timedelta(seconds=300)
    second = {
        "app.candidates": [
            fixture_row(
                fixtures, "candidates", 0, NEXT_UPPER, title="Updated title", is_deleted=False
            ),
            fixture_row(fixtures, "candidates", 1, NEXT_UPPER, is_deleted=True),
            fixture_row(fixtures, "candidates", 2, lower, title="Stale replay"),
            fixture_row(fixtures, "candidates", 3, INITIAL_UPPER),
            fixture_row(fixtures, "candidates", 4, lower),
            fixture_row(fixtures, "candidates", 5, lower - timedelta(microseconds=1)),
        ],
        "app.jobs": [
            fixture_row(fixtures, "jobs", 0, NEXT_UPPER, is_deleted=True),
            fixture_row(fixtures, "jobs", 2, NEXT_UPPER + timedelta(microseconds=1)),
        ],
    }
    seed_postgres(config, second)
    clock = NEXT_UPPER + lag

    advance_watermark = core.advance_watermark

    def fail_after_jobs(session, settings, source, upper):
        if source == "app.jobs":
            raise RuntimeError("simulated failure after raw commit")
        advance_watermark(session, settings, source, upper)

    with monkeypatch.context() as attempt:
        attempt.setattr(core, "advance_watermark", fail_after_jobs)
        with pytest.raises(RuntimeError, match="after raw commit"):
            core.ingest(spark, config, "next")

    candidate_snapshot = current_snapshot_id(spark, config, "lake.candidates")
    jobs_snapshot = current_snapshot_id(spark, config, "lake.jobs")
    assert candidate_snapshot != first_snapshot
    assert core.read_watermark(spark, config, "app.candidates") == NEXT_UPPER
    assert core.read_watermark(spark, config, "app.jobs") == INITIAL_UPPER
    assert raw_entities(spark, config, "jobs")[first["app.jobs"][0]["job_id"]]["is_deleted"]

    core.ingest(spark, config, "next")
    assert current_snapshot_id(spark, config, "lake.candidates") == candidate_snapshot
    assert current_snapshot_id(spark, config, "lake.jobs") == jobs_snapshot
    assert core.read_watermark(spark, config, "app.candidates") == NEXT_UPPER
    assert core.read_watermark(spark, config, "app.jobs") == NEXT_UPPER
    latest = raw_entities(spark, config, "candidates")
    deltas = second["app.candidates"]
    ids = [row["candidate_id"] for row in deltas]
    assert latest[ids[0]]["title"] == "Updated title"
    assert latest[ids[1]]["is_deleted"]
    assert latest[ids[2]] == candidates[ids[2]]
    assert set(latest) == set(ids[:5])
    latest_jobs = raw_entities(spark, config, "jobs")
    assert set(latest_jobs) == {row["job_id"] for row in first["app.jobs"]}
    assert latest_jobs[first["app.jobs"][0]["job_id"]]["is_deleted"]
    assert raw_entities(spark, config, "candidates", snapshot=first_snapshot) == candidates

    state_snapshot = current_snapshot_id(spark, config, "lake.ingestion_state")
    core.ingest(spark, config, "next")
    assert current_snapshot_id(spark, config, "lake.ingestion_state") == state_snapshot
    assert current_snapshot_id(spark, config, "lake.candidates") == candidate_snapshot
    assert current_snapshot_id(spark, config, "lake.jobs") == jobs_snapshot

    collision = {**deltas[0], "title": "Conflicting content"}
    seed_postgres(config, {"app.candidates": [collision]})
    with pytest.raises(ValueError, match="Conflicting payload at equal updated_at"):
        core.ingest(spark, config, "conflict")
    assert current_snapshot_id(spark, config, "lake.candidates") == candidate_snapshot
    assert current_snapshot_id(spark, config, "lake.ingestion_state") == state_snapshot

    events = read_table(spark, config, "lake.run_manifest")
    assert events.schema == spark_schema("lake.run_manifest")
    assert not events.where(functions.col("num_executors") != 1).count()
    assert not events.where(
        functions.col("matcher").isNotNull() | functions.col("input_snapshot_id").isNotNull()
    ).count()
    assert [
        (row.run_id, row.status, row.rows_in, row.rows_out)
        for row in events.orderBy("started_at").collect()
    ] == [
        ("initial", "SUCCEEDED", 4, 4),
        ("next", "FAILED", 7, 6),
        ("next", "SUCCEEDED", 5, 0),
        ("next", "SUCCEEDED", 5, 0),
        ("conflict", "FAILED", 3, 0),
    ]


def test_a_second_writer_cannot_take_the_ingestion_lock(isolated_sources):
    config = isolated_sources
    with core.serialized_ingestion(config), pytest.raises(RuntimeError, match="warehouse lock"):
        with core.serialized_ingestion(config):
            pytest.fail("A concurrent ingestion writer acquired the same lock")
    with core.serialized_ingestion(config):
        pass


@pytest.mark.parametrize("committed", [False, True], ids=["rejected", "lost-acknowledgment"])
def test_ingest_recovers_when_manifest_write_is_unconfirmed(
    spark, isolated_sources, monkeypatch, caplog, committed
):
    config = isolated_sources
    monkeypatch.setattr(core, "source_time", lambda _: INITIAL_UPPER + timedelta(seconds=60))
    fixtures = validate_fixtures()
    sources = {
        f"app.{entity}": [fixture_row(fixtures, entity, 0, INITIAL_UPPER)]
        for entity in ("candidates", "jobs")
    }
    seed_postgres(config, sources)
    initialize_lake(spark, config)
    logical = "lake.run_manifest"
    manifest = table_name(config, logical)
    append = run_logging.append_rows

    def lose_acknowledgment(*args):
        append(*args)
        raise OSError("lost manifest commit acknowledgment")

    with monkeypatch.context() as attempt:
        if committed:
            attempt.setattr(run_logging, "append_rows", lose_acknowledgment)
            failure, message = OSError, "lost manifest commit acknowledgment"
        else:
            spark.sql(
                f"ALTER TABLE {manifest} SET TBLPROPERTIES "
                "('write.distribution-mode'='invalid-readiness-mode')"
            )
            failure, message = IllegalArgumentException, "invalid-readiness-mode"
        with pytest.raises(failure, match=message):
            core.ingest(spark, config, "manifest-recovery")

    [record] = [r for r in caplog.records if r.name == run_logging.__name__]
    terminal = json.loads(record.args[0])
    assert terminal["manifest_write_confirmed"] is False
    assert (terminal["status"], terminal["rows_out"], terminal["num_executors"]) == (
        "SUCCEEDED",
        2,
        1,
    )
    assert read_table(spark, config, logical).count() == int(committed)
    for source in sources:
        assert core.read_watermark(spark, config, source) == INITIAL_UPPER
    data_tables = ("lake.candidates", "lake.jobs", "lake.ingestion_state")
    snapshots = [current_snapshot_id(spark, config, table) for table in data_tables]
    assert all(snapshots)

    if not committed:
        spark.sql(f"ALTER TABLE {manifest} UNSET TBLPROPERTIES ('write.distribution-mode')")
    core.ingest(spark, config, "manifest-recovery")
    assert [current_snapshot_id(spark, config, table) for table in data_tables] == snapshots
    events = read_table(spark, config, logical).orderBy("started_at").collect()
    assert [row.rows_out for row in events] == ([2, 0] if committed else [0])
    assert len({row.started_at for row in events}) == len(events)
    assert all(row.rows_in == 2 and row.status == "SUCCEEDED" for row in events)
    assert all(row.run_id == "manifest-recovery" and row.num_executors == 1 for row in events)


def test_spark_submit_cli_bootstraps_and_ingests(spark, isolated_sources, tmp_path):
    config = isolated_sources
    fixtures = validate_fixtures()
    timestamp = datetime(2000, 1, 1, tzinfo=UTC)
    candidate = fixture_row(fixtures, "candidates", 0, timestamp)
    seed_postgres(config, {"app.candidates": [candidate]})
    profile = tmp_path / "cli.yaml"
    profile.write_text(
        yaml.safe_dump(
            {
                "extends": str(ROOT / "conf/local.yaml"),
                **{key: config[key] for key in ("catalog", "tables")},
            }
        )
    )
    subprocess.run(
        [
            "spark-submit",
            "stages/ingest/run.py",
            "--config",
            str(profile),
            "--run-id",
            "test-cli",
        ],
        cwd=ROOT,
        check=True,
        timeout=120,
    )
    raw = raw_entities(spark, config, "candidates")
    assert set(raw) == {candidate["candidate_id"]}
    assert raw[candidate["candidate_id"]]["run_id"] == "test-cli"
    event = read_table(spark, config, "lake.run_manifest").first()
    assert (event.run_id, event.status, event.rows_in, event.rows_out) == (
        "test-cli",
        "SUCCEEDED",
        1,
        1,
    )
