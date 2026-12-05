import pytest
from py4j.protocol import Py4JJavaError
from pyspark.errors import PySparkException
from pyspark.sql import DataFrame
from pyspark.sql import functions as sf

from common.contracts import spark_rows, spark_schema
from common.digest import BUCKET_COUNT, compute_run_digest, compute_run_digest_from_rows
from scripts.validate_fixtures import validate_fixtures

pytestmark = pytest.mark.integration


@pytest.mark.parametrize("partitions", [1, 4])
def test_spark_digest_of_fixture_lsh_rows_equals_python_digest(spark, partitions):
    rows = [row for row in validate_fixtures()["lake.matches"] if row["matcher"] == "lsh"]
    frame = spark.createDataFrame(
        spark_rows("lake.matches", rows), spark_schema("lake.matches")
    ).repartition(partitions)
    assert frame.rdd.getNumPartitions() == partitions
    assert compute_run_digest(frame) == compute_run_digest_from_rows(rows)


def test_spark_digest_does_not_depend_on_the_session_time_zone(spark):
    rows = [row for row in validate_fixtures()["lake.matches"] if row["matcher"] == "lsh"]
    rows = [{**rows[0], "semantic_score": None, "computed_at": "2026-11-18T09:15:30.123456Z"}]
    frame = spark.createDataFrame(spark_rows("lake.matches", rows), spark_schema("lake.matches"))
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
    rows = [row for row in validate_fixtures()["lake.matches"] if row["matcher"] == "lsh"][:1]
    frame = spark.createDataFrame(
        spark_rows("lake.matches", rows), spark_schema("lake.matches")
    ).withColumn("skill_score", sf.lit(float("nan")))
    with pytest.raises((PySparkException, Py4JJavaError), match="skill_score must be finite"):
        compute_run_digest(frame)


def build_many_job_rows(job_count: int) -> list[dict]:
    template = next(row for row in validate_fixtures()["lake.matches"] if row["matcher"] == "lsh")
    return [{**template, "job_id": f"job_{index:05d}"} for index in range(job_count)]


@pytest.mark.parametrize("partitions", [1, 4])
def test_spark_digest_collects_at_most_one_row_per_bucket(spark, monkeypatch, partitions):
    rows = build_many_job_rows(1000)
    frame = spark.createDataFrame(
        spark_rows("lake.matches", rows), spark_schema("lake.matches")
    ).repartition(partitions)
    collected_sizes = []
    original_collect = DataFrame.collect

    def recording_collect(self):
        result = original_collect(self)
        collected_sizes.append(len(result))
        return result

    monkeypatch.setattr(DataFrame, "collect", recording_collect)
    digest = compute_run_digest(frame)
    monkeypatch.undo()
    assert BUCKET_COUNT == 256
    assert collected_sizes, "the digest must collect its bucket hashes"
    assert max(collected_sizes) <= BUCKET_COUNT
    assert digest == compute_run_digest_from_rows(rows)
