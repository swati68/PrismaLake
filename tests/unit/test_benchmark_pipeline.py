import sys
from contextlib import nullcontext
from unittest.mock import Mock

import pytest

from scripts import benchmark_postgres
from scripts.benchmark_pipeline import assess, collect


def test_b3_comparison_requires_fixed_observed_counts_and_full_stage_coverage():
    config = {
        "environment": "dataproc",
        "scale": {"factor": 10, "source_warehouse": "hdfs:///base"},
        "spark": {"num_executors": 4, "fixed_executors": True},
        "inputs": {"snapshots": {}},
        "features": {"model_name": "test-model"},
    }
    stages = ["features", "match", "publish"]
    records = [
        {
            "stage": stage,
            "matcher": "lsh" if stage == "match" else None,
            "status": "SUCCEEDED",
            "num_executors": 4,
        }
        for stage in stages
    ]
    assert assess("B3", config, "synthetic", records, stages)["comparison_eligible"]
    exported = assess("B3", config, "synthetic", records, stages, collect_only=True)
    assert not exported["comparison_eligible"]
    assert exported["executor_measurement"] is None
    records[0]["num_executors"] = 2
    report = assess("B3", config, "synthetic", records[:-1], stages)
    assert not report["comparison_eligible"]
    assert report["missing_stages"] == ["publish"]
    assert "Observed worker count differs from requested" in report["limitations"]


def test_b2_requires_lsh_and_observed_fixed_workers_for_sample_scale():
    stages = ["ingest", "features", "match", "publish"]
    config = {
        "environment": "dataproc",
        "scale": {"factor": 1},
        "spark": {"num_executors": 4, "fixed_executors": True},
        "inputs": {"snapshots": {}},
        "features": {"model_name": "test-model"},
    }
    records = [
        {
            "stage": stage,
            "matcher": "lsh" if stage == "match" else None,
            "status": "SUCCEEDED",
            "num_executors": 4,
        }
        for stage in stages
    ]
    assert assess("B2", config, "real-sample", records, stages)["comparison_eligible"]
    records[2].update(matcher="exact", num_executors=2)
    result = assess("B2", config, "real-sample", records, stages)
    assert result["missing_stages"] == ["match"]
    assert "Observed worker count differs from requested" in result["limitations"]
    assert not result["comparison_eligible"]


def test_derived_iceberg_only_measurements_never_certify_publication():
    config = {
        "environment": "dataproc",
        "scale": {"factor": 100, "source_warehouse": "hdfs:///base"},
        "spark": {"num_executors": 4, "fixed_executors": True},
        "inputs": {"snapshots": {}},
        "features": {"model_name": "test-model"},
    }
    stages = ["features", "match"]
    rows = [
        {
            "stage": stage,
            "matcher": "lsh" if stage == "match" else None,
            "status": "SUCCEEDED",
            "num_executors": 4,
        }
        for stage in stages
    ]
    report = assess("B2", config, "synthetic", rows, stages)
    assert report["missing_stages"] == ["publish"]
    assert not report["comparison_eligible"]


def test_manifest_collector_pins_yarn_client_mode(monkeypatch):
    config = {
        "environment": "dataproc",
        "spark": {"master": None, "num_executors": 4, "conf": {"spark.executor.cores": 1}},
    }
    create = Mock()
    monkeypatch.setattr("scripts.benchmark_pipeline.create_spark", create)
    monkeypatch.setattr("scripts.benchmark_pipeline.manifest_records", lambda *_: [])
    assert collect(config, "run") == []
    spark_settings = create.call_args.args[0]["spark"]
    assert spark_settings["master"] == "yarn"
    assert spark_settings["conf"] == {
        "spark.executor.cores": 1,
        "spark.submit.deployMode": "client",
    }
    assert "spark.submit.deployMode" not in config["spark"]["conf"]


@pytest.mark.parametrize(
    ("sizes", "eligible"),
    [(["1000"], False), (["1000", "10000", "100000", "full"], True)],
)
def test_only_complete_b1_size_series_is_comparison_eligible(
    monkeypatch, tmp_path, sizes, eligible
):
    vectors = tmp_path / "vectors.jsonl"
    vectors.write_text("")
    query = tmp_path / "query.json"
    query.write_text("[1,0,0]")
    output = tmp_path / "report.json"
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "benchmark",
            "--config",
            "conf/local.yaml",
            "--output",
            str(output),
            "--dataset",
            "test",
            "--data-kind",
            "real",
            "b1",
            "--vectors",
            str(vectors),
            "--query-vector",
            str(query),
            "--embedding-model",
            "test",
            "--expected-full-candidates",
            "210250",
            "--sizes",
            *sizes,
        ],
    )
    monkeypatch.setattr(
        benchmark_postgres,
        "load_config",
        lambda _: {"environment": "local", "features": {"embedding_dimensions": 3}},
    )
    connection = Mock()
    connection.execute.return_value.fetchone.return_value = ("test",)
    monkeypatch.setattr(benchmark_postgres, "connect", lambda *_: nullcontext(connection))
    monkeypatch.setattr(
        benchmark_postgres,
        "b1",
        lambda *args, **kwargs: {"cases": [{"status": "measured"}]},
    )
    writer = Mock()
    monkeypatch.setattr(benchmark_postgres, "write_result", writer)
    assert benchmark_postgres.main() == 0
    assert writer.call_args.kwargs["comparison_eligible"] is eligible
