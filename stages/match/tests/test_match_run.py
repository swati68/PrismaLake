"""End-to-end match stage on fixture tables with lake I/O replaced in memory."""

import sys
from contextlib import contextmanager

import pytest
from helpers import as_json

from common.config import ROOT, load_config
from common.contracts import read_jsonl, spark_rows, spark_schema, validate_rows
from common.matching_config import validate_weights
from common.run_logging import RunMetrics
from stages.match import run

TABLES = ("lake.candidate_features", "lake.job_features", "lake.candidates", "lake.jobs")


@pytest.fixture
def lake(spark, monkeypatch):
    frames = {}
    for table in TABLES:
        rows = read_jsonl(ROOT / f"data/fixtures/{table.replace('.', '_')}.jsonl")
        frames[table] = spark.createDataFrame(spark_rows(table, rows), spark_schema(table))
    written, events = {}, []

    def read_table(_spark, _config, logical, *, snapshot_id=None):
        if logical == "lake.matches":
            empty = _spark.createDataFrame([], spark_schema("lake.matches"))
            frames_written = list(written.values())
            result = empty
            for frame in frames_written:
                result = result.unionByName(frame)
            return result
        return frames[logical]

    def replace_rows(dataframe, _config, logical, filters, **options):
        assert logical == "lake.matches"
        written[filters["run_id"], filters["matcher"]] = dataframe.persist()

    @contextmanager
    def log_run(_spark, _config, run_id, stage, *, input_snapshot_id=None, matcher=None):
        metrics = RunMetrics()
        yield metrics
        events.append((run_id, stage, matcher, metrics.rows_in, metrics.rows_out))

    monkeypatch.setattr(run, "read_table", read_table)
    monkeypatch.setattr(run, "replace_rows", replace_rows)
    monkeypatch.setattr(run, "log_run", log_run)
    monkeypatch.setattr(run, "current_snapshot_id", lambda *args: None)
    monkeypatch.setattr(run, "match_commit", lambda *args: None)
    monkeypatch.setattr(run, "run_manifest", lambda *args: events)
    monkeypatch.setattr(
        run, "successful_matchers", lambda manifest: {event[2] for event in manifest}
    )
    monkeypatch.setattr(run, "read_input_snapshots", lambda *_: {name: None for name in TABLES})
    monkeypatch.setattr(run, "create_spark", lambda *args: spark)
    monkeypatch.setattr(spark, "stop", lambda: None)
    return written, events


def run_stage(monkeypatch, *extra):
    monkeypatch.setenv("LOCAL_SOURCE_PASSWORD", "x")
    monkeypatch.setenv("LOCAL_SERVING_PASSWORD", "x")
    monkeypatch.setenv("LOCAL_POSTGRES_PASSWORD", "x")
    argv = ["run.py", "--config", str(ROOT / "conf/local.yaml"), "--run-id", "fixture-v1", *extra]
    monkeypatch.setattr(sys, "argv", argv)
    run.main()


def test_all_matchers_write_valid_slices_without_deleted_entities(lake, monkeypatch):
    written, events = lake
    run_stage(monkeypatch)
    assert set(written) == {("fixture-v1", name) for name in ("lsh", "keyword", "exact")}
    rows = [as_json(r) for frame in written.values() for r in frame.collect()]
    validate_rows("lake.matches", rows)
    deleted = {
        r["candidate_id"]
        for r in read_jsonl(ROOT / "data/fixtures/lake_candidates.jsonl")
        if r["is_deleted"]
    } | {r["job_id"] for r in read_jsonl(ROOT / "data/fixtures/lake_jobs.jsonl") if r["is_deleted"]}
    assert not {r["candidate_id"] for r in rows} & deleted
    assert not {r["job_id"] for r in rows} & deleted
    assert [(e[1], e[2]) for e in events] == [
        ("match", "lsh"),
        ("match", "keyword"),
        ("match", "exact"),
    ]
    assert all(e[4] > 0 for e in events)


def test_single_matcher_flag_writes_only_its_slice(lake, monkeypatch):
    written, events = lake
    run_stage(monkeypatch, "--matcher", "keyword")
    assert set(written) == {("fixture-v1", "keyword")}
    assert [e[2] for e in events] == ["keyword"]


def test_rerun_replaces_the_slice_with_identical_rankings(lake, monkeypatch):
    written, events = lake
    run_stage(monkeypatch, "--matcher", "exact")
    first = sorted(
        (r.job_id, r.candidate_id, r.rank, r.final_score, r.computed_at)
        for r in written["fixture-v1", "exact"].collect()
    )
    run_stage(monkeypatch, "--matcher", "exact")
    second = sorted(
        (r.job_id, r.candidate_id, r.rank, r.final_score, r.computed_at)
        for r in written["fixture-v1", "exact"].collect()
    )
    assert first == second
    assert [event[2] for event in events] == ["exact"]


def test_config_weights_are_set():
    config = load_config(
        ROOT / "conf/local.yaml",
        environ={
            "LOCAL_SOURCE_PASSWORD": "x",
            "LOCAL_SERVING_PASSWORD": "x",
            "LOCAL_POSTGRES_PASSWORD": "x",
        },
    )
    assert validate_weights(config["matching"]["weights"])
