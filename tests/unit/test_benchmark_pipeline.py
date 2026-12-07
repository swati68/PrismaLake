import sys
from contextlib import nullcontext
from unittest.mock import Mock

import pytest

from scripts import benchmark_postgres
from scripts.benchmark_pipeline import assess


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
