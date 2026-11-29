import os

import pytest
from pyspark.sql import functions

from common.config import ROOT, load_config, table_name
from common.contracts import spark_rows, spark_schema
from common.spark import catalog_settings
from common.tables import append_rows, current_snapshot_id, initialize_lake, read_table
from scripts import generate_scale
from scripts.generate_scale import RAW_TABLES, generate, scale_rows
from scripts.validate_fixtures import validate_fixtures

pytestmark = pytest.mark.integration


def isolated_config(session, factor, baseline, destination):
    config = load_config(
        ROOT / f"conf/local_scale_{factor}x.yaml",
        environ={
            **os.environ,
            "PRISMALAKE_LOCAL_WAREHOUSE": baseline,
            f"PRISMALAKE_LOCAL_WAREHOUSE_{factor}X": destination,
        },
        lake_only=True,
    )
    config["catalog"]["name"] = f"test_scale_{factor}"
    for name, value in catalog_settings(config["catalog"]).items():
        session.conf.set(name, value)
    return config


def assert_layout_and_distribution(session, config, source, logical, factor):
    original = read_table(session, source, logical)
    scaled = read_table(session, config, logical)
    assert scaled.schema == spark_schema(logical)
    name = table_name(config, logical)
    assert session.table(f"{name}.partitions").schema["partition"].dataType.fieldNames() == [
        "category"
    ]
    key = "candidate_id" if logical == "lake.candidates" else "job_id"
    stats = scaled.agg(
        functions.count("*").alias("rows"), functions.countDistinct(key).alias("unique_ids")
    ).first()
    assert stats.rows == stats.unique_ids == original.count() * factor
    if factor == 1:
        assert scaled.exceptAll(original).count() == 0
        return
    prefix = f"scale-{factor}x:{logical.split('.')[1]}:"
    assert scaled.where(~functions.col(key).startswith(prefix)).count() == 0
    assert scaled.where(functions.col("run_id") != "test-run").count() == 0
    payload = [name for name in original.columns if name not in (key, "run_id")]
    expected = (
        original.groupBy(*payload).count().withColumn("count", functions.col("count") * factor)
    )
    actual = scaled.groupBy(*payload).count()
    assert actual.exceptAll(expected).count() == 0


def test_scale_warehouses_copy_exact_distributions_and_reuse_snapshots(
    spark, config, tmp_path, monkeypatch
):
    session = spark.newSession()
    baseline = (tmp_path / "baseline").as_uri()
    source = {
        **config,
        "catalog": {**config["catalog"], "name": "test_scale_baseline", "warehouse": baseline},
    }
    for name, value in catalog_settings(source["catalog"]).items():
        session.conf.set(name, value)
    initialize_lake(session, source)
    fixtures = validate_fixtures()
    for logical in RAW_TABLES:
        rows = fixtures[logical][:2] + [next(row for row in fixtures[logical] if row["is_deleted"])]
        rows[1] = {**rows[1], "category": None}
        frame = session.createDataFrame(spark_rows(logical, rows), spark_schema(logical))
        append_rows(frame, source, logical)
    original_snapshots = {
        logical: current_snapshot_id(session, source, logical) for logical in RAW_TABLES
    }

    for factor in (1, 10, 100):
        destination = (tmp_path / f"output-{factor}x").as_uri()
        target = isolated_config(session, factor, baseline, destination)
        target["inputs"]["snapshots"] = original_snapshots
        if factor == 10:

            def fail_second_write(frame, key, logical, factor, run_id):
                if logical == "lake.jobs":
                    raise RuntimeError("second table write interrupted")
                return scale_rows(frame, key, logical, factor, run_id)

            with monkeypatch.context() as patch:
                patch.setattr(generate_scale, "scale_rows", fail_second_write)
                with pytest.raises(RuntimeError, match="second table write interrupted"):
                    generate(session, target, "test-run")
            committed = current_snapshot_id(session, target, "lake.candidates")
            assert committed is not None
            assert current_snapshot_id(session, target, "lake.jobs") is None

        result = generate(session, target, "test-run")
        assert result["factor"] == factor
        if factor == 10:
            assert result["tables"]["lake.candidates"]["output_snapshot_id"] == committed
            assert result["tables"]["lake.candidates"]["reused"]
            assert not result["tables"]["lake.jobs"]["reused"]
        for logical in RAW_TABLES:
            assert result["tables"][logical]["input_snapshot_id"] == original_snapshots[logical]
            assert result["tables"][logical]["input_rows"] == 3
            assert result["tables"][logical]["output_rows"] == 3 * factor
            assert_layout_and_distribution(session, target, source, logical, factor)
        assert read_table(session, target, "lake.ingestion_state").count() == 0

    retry = generate(session, target, "test-run")
    assert all(row["reused"] for row in retry["tables"].values())
    assert {logical: item["output_snapshot_id"] for logical, item in retry["tables"].items()} == {
        logical: item["output_snapshot_id"] for logical, item in result["tables"].items()
    }
    with pytest.raises(ValueError, match="different data"):
        generate(session, target, "other-run")
    assert {
        logical: current_snapshot_id(session, source, logical) for logical in RAW_TABLES
    } == original_snapshots


def test_scale_ids_are_repeatable_and_unique_for_colon_delimited_source_ids(spark):
    frame = spark.createDataFrame(
        [("3:source", "old"), ("source", "old")], "job_id string, run_id string"
    )
    first = scale_rows(frame.repartition(2), "job_id", "lake.jobs", 10, "first")
    second = scale_rows(frame.repartition(1), "job_id", "lake.jobs", 10, "second")
    assert first.select("job_id").distinct().count() == 20
    assert first.select("job_id").exceptAll(second.select("job_id")).count() == 0
