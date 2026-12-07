"""Exercise Iceberg rather than a mocked writer for durable pins and slices."""

import pytest
from pyspark.sql import functions as sf

from common.contracts import spark_rows, spark_schema
from common.run_inputs import pin_snapshot
from common.spark import catalog_settings
from common.tables import (
    append_rows,
    current_snapshot_id,
    initialize_lake,
    match_commit,
    merge_run_rows,
    read_table,
    replace_rows,
)

pytestmark = pytest.mark.integration


@pytest.fixture
def isolated_lake(spark, config, tmp_path):
    session = spark.newSession()
    catalog = {**config["catalog"], "name": "slice_checks", "warehouse": tmp_path.as_uri()}
    for key, value in catalog_settings(catalog).items():
        session.conf.set(key, value)
    isolated = {**config, "catalog": catalog}
    initialize_lake(session, isolated)
    return session, isolated


def test_pin_survives_raw_update_and_rejects_conflicting_explicit_snapshot(
    isolated_lake, loaded_fixtures
):
    spark, config = isolated_lake
    table = "lake.candidates"
    rows = [loaded_fixtures[table][0]]
    frame = spark.createDataFrame(spark_rows(table, rows), spark_schema(table))
    first = pin_snapshot(spark, config, table, "first", use_configured=True)
    append_rows(frame, config, table)
    current = current_snapshot_id(spark, config, table)
    assert current != first
    assert pin_snapshot(spark, config, table, "first") == first
    assert read_table(spark, config, table, snapshot_id=first).count() == 0
    config["inputs"] = {"snapshots": {table: current}}
    with pytest.raises(ValueError, match="conflicts with the pin"):
        pin_snapshot(spark, config, table, "first", use_configured=True)


def test_merge_replaces_run_rows_in_mixed_unpartitioned_file(isolated_lake, loaded_fixtures):
    spark, config = isolated_lake
    table = "lake.candidate_features"
    first, stale = loaded_fixtures[table][:2]
    other = {**stale, "run_id": "other"}
    rows = spark.createDataFrame(spark_rows(table, [first, stale, other]), spark_schema(table))
    append_rows(rows.coalesce(1), config, table)
    replacement = rows.where((sf.col("run_id") == first["run_id"]) & (sf.col("id") == first["id"]))
    merge_run_rows(spark, config, table, replacement, first["run_id"])
    assert {(row.run_id, row.id) for row in read_table(spark, config, table).collect()} == {
        (first["run_id"], first["id"]),
        ("other", stale["id"]),
    }


def test_matcher_overwrite_rejects_foreign_rows_and_records_empty_commit(
    isolated_lake, loaded_fixtures
):
    spark, config = isolated_lake
    table = "lake.matches"
    source = next(row for row in loaded_fixtures[table] if row["matcher"] == "lsh")
    frame = spark.createDataFrame(spark_rows(table, [source]), spark_schema(table))
    filters = {"run_id": source["run_id"], "matcher": "lsh"}
    with pytest.raises(ValueError, match="outside"):
        replace_rows(frame, config, table, {**filters, "matcher": "exact"})
    append_rows(frame, config, table)
    replace_rows(
        frame.limit(0),
        config,
        table,
        filters,
        base_snapshot=current_snapshot_id(spark, config, table),
        summary={"prismalake.match_slice": "empty-lsh"},
    )
    assert read_table(spark, config, table).count() == 0
    assert match_commit(spark, config, table, "empty-lsh")


def test_first_empty_matcher_slice_records_a_commit(isolated_lake):
    spark, config = isolated_lake
    table = "lake.matches"
    replace_rows(
        spark.createDataFrame([], spark_schema(table)),
        config,
        table,
        {"run_id": "empty", "matcher": "keyword"},
        summary={"prismalake.match_slice": "empty-keyword"},
    )
    assert match_commit(spark, config, table, "empty-keyword")


def test_match_retry_repairs_missing_manifest_without_rewriting_slice(isolated_lake, monkeypatch):
    from common import run_logging
    from stages.match.matchers.keyword import KEYWORD
    from stages.match.run import run_matcher

    spark, config = isolated_lake
    table = "lake.matches"
    jobs = spark.createDataFrame([], "job_id string")
    candidates = spark.createDataFrame([], "candidate_id string")

    def unavailable(*args):
        raise RuntimeError("manifest unavailable")

    with monkeypatch.context() as failure:
        failure.setattr(run_logging, "append_rows", unavailable)
        with pytest.raises(RuntimeError, match="manifest unavailable"):
            run_matcher(spark, config, "resume", KEYWORD, jobs, candidates, None)
    committed = current_snapshot_id(spark, config, table)
    assert committed is not None
    run_matcher(spark, config, "resume", KEYWORD, jobs, candidates, None)
    assert current_snapshot_id(spark, config, table) == committed
    (event,) = read_table(spark, config, "lake.run_manifest").collect()
    assert (event.run_id, event.matcher, event.status, event.rows_out) == (
        "resume",
        "keyword",
        "SUCCEEDED",
        0,
    )


def test_features_retry_keeps_first_output_and_uses_original_raw_jobs(
    isolated_lake, loaded_fixtures, monkeypatch
):
    from stages.features import run

    spark, config = isolated_lake
    for table in ("lake.candidates", "lake.jobs"):
        frame = spark.createDataFrame(
            spark_rows(table, loaded_fixtures[table][:1]), spark_schema(table)
        )
        append_rows(frame, config, table)

    def fail_job_merge(spark, config, logical, frame, run_id):
        if logical == "lake.job_features":
            raise RuntimeError("job feature write interrupted")
        merge_run_rows(spark, config, logical, frame, run_id)

    with monkeypatch.context() as interruption:
        interruption.setattr(run, "merge_run_rows", fail_job_merge)
        with pytest.raises(RuntimeError, match="interrupted"):
            run.run_features(spark, config, "feature-retry")
    candidates_before = current_snapshot_id(spark, config, "lake.candidate_features")
    jobs = "lake.jobs"
    extra = spark.createDataFrame(spark_rows(jobs, loaded_fixtures[jobs][1:2]), spark_schema(jobs))
    append_rows(extra, config, jobs)
    run.run_features(spark, config, "feature-retry")
    assert current_snapshot_id(spark, config, "lake.candidate_features") == candidates_before
    assert read_table(spark, config, "lake.job_features").count() == 1
    statuses = {row.status for row in read_table(spark, config, "lake.run_manifest").collect()}
    assert statuses == {"FAILED", "SUCCEEDED"}
