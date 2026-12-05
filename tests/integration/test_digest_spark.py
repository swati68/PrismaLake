import pytest
from py4j.protocol import Py4JJavaError
from pyspark.errors import PySparkException
from pyspark.sql import DataFrame
from pyspark.sql import functions as sf

from common.contracts import spark_rows, spark_schema
from common.digest import aggregate_row_words, compute_run_digest, compute_run_digest_from_rows
from scripts.validate_fixtures import validate_fixtures

pytestmark = pytest.mark.integration


def to_frame(spark, rows: list[dict]) -> DataFrame:
    return spark.createDataFrame(spark_rows("lake.matches", rows), spark_schema("lake.matches"))


def fixture_lsh_rows() -> list[dict]:
    return [row for row in validate_fixtures()["lake.matches"] if row["matcher"] == "lsh"]


def build_many_job_rows(job_count: int) -> list[dict]:
    template = fixture_lsh_rows()[0]
    return [{**template, "job_id": f"job_{index:05d}"} for index in range(job_count)]


@pytest.mark.parametrize("partitions", [1, 4])
def test_spark_digest_of_fixture_lsh_rows_equals_python_digest(spark, partitions):
    rows = fixture_lsh_rows()
    frame = to_frame(spark, rows).repartition(partitions)
    assert frame.rdd.getNumPartitions() == partitions
    assert compute_run_digest(frame) == compute_run_digest_from_rows(rows)


def test_spark_digest_does_not_depend_on_the_session_time_zone(spark):
    rows = fixture_lsh_rows()
    rows = [{**rows[0], "semantic_score": None, "computed_at": "2026-11-18T09:15:30.123456Z"}]
    frame = to_frame(spark, rows)
    previous = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "Asia/Tokyo")
    try:
        assert compute_run_digest(frame) == compute_run_digest_from_rows(rows)
    finally:
        spark.conf.set("spark.sql.session.timeZone", previous)


def test_spark_digest_of_an_empty_frame_equals_the_python_digest(spark):
    frame = spark.createDataFrame([], spark_schema("lake.matches"))
    assert compute_run_digest(frame) == compute_run_digest_from_rows([])


def test_spark_digest_rejects_nan_scores(spark):
    frame = to_frame(spark, fixture_lsh_rows()[:1]).withColumn("skill_score", sf.lit(float("nan")))
    with pytest.raises((PySparkException, Py4JJavaError), match="skill_score must be finite"):
        compute_run_digest(frame)


@pytest.mark.parametrize("partitions", [1, 4, 37])
def test_spark_digest_equals_python_digest_at_any_partitioning(spark, partitions):
    rows = build_many_job_rows(1000)  # sums exceed 2**32: exercises DECIMAL formatting
    frame = to_frame(spark, rows).repartition(partitions)
    assert compute_run_digest(frame) == compute_run_digest_from_rows(rows)


def test_spark_digest_ignores_row_order(spark):
    rows = build_many_job_rows(200)
    shuffled = to_frame(spark, rows).orderBy(sf.rand(3)).repartition(5)
    assert compute_run_digest(shuffled) == compute_run_digest_from_rows(rows)


def test_spark_digest_handles_empty_partitions(spark):
    rows = build_many_job_rows(3)
    frame = to_frame(spark, rows).repartition(8)
    assert compute_run_digest(frame) == compute_run_digest_from_rows(rows)


def test_spark_digest_detects_a_duplicated_row(spark):
    rows = build_many_job_rows(10)
    # spark_rows rejects duplicate keys, so the duplicate joins by union.
    duplicated = to_frame(spark, rows).union(to_frame(spark, rows[:1]))
    assert compute_run_digest(duplicated) != compute_run_digest_from_rows(rows)


def test_spark_digest_encodes_null_scores_as_null(spark):
    rows = [{**row, "semantic_score": None} for row in build_many_job_rows(5)]
    assert compute_run_digest(to_frame(spark, rows)) == compute_run_digest_from_rows(rows)


@pytest.mark.parametrize("partitions", [1, 4])
def test_spark_digest_collects_one_row(spark, monkeypatch, partitions):
    rows = build_many_job_rows(1000)
    frame = to_frame(spark, rows).repartition(partitions)
    collected_sizes = []
    original_collect = DataFrame.collect

    def recording_collect(self):
        result = original_collect(self)
        collected_sizes.append(len(result))
        return result

    monkeypatch.setattr(DataFrame, "collect", recording_collect)
    digest = compute_run_digest(frame)
    monkeypatch.undo()
    assert collected_sizes == [1]
    assert digest == compute_run_digest_from_rows(rows)


def test_spark_digest_shuffles_only_partial_results(spark, capsys):
    aggregate_row_words(to_frame(spark, build_many_job_rows(10))).explain()
    plan = capsys.readouterr().out
    assert plan.count("Exchange") == 1
    assert "Exchange SinglePartition" in plan
    assert "partial_sum" in plan
