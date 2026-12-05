import pytest

from common.contracts import spark_rows, spark_schema
from common.digest import compute_payload_digest, compute_payload_digest_from_rows
from scripts.validate_fixtures import validate_fixtures

pytestmark = pytest.mark.integration


@pytest.mark.parametrize("partitions", [1, 4])
def test_spark_digest_of_fixture_lsh_rows_equals_python_digest(spark, partitions):
    rows = [row for row in validate_fixtures()["lake.matches"] if row["matcher"] == "lsh"]
    frame = spark.createDataFrame(
        spark_rows("lake.matches", rows), spark_schema("lake.matches")
    ).repartition(partitions)
    assert frame.rdd.getNumPartitions() == partitions
    assert compute_payload_digest(frame) == compute_payload_digest_from_rows(rows)


def test_spark_digest_does_not_depend_on_the_session_time_zone(spark):
    rows = [row for row in validate_fixtures()["lake.matches"] if row["matcher"] == "lsh"]
    rows = [{**rows[0], "semantic_score": None, "computed_at": "2026-11-18T09:15:30.123456Z"}]
    frame = spark.createDataFrame(spark_rows("lake.matches", rows), spark_schema("lake.matches"))
    previous = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "Asia/Tokyo")
    try:
        assert compute_payload_digest(frame) == compute_payload_digest_from_rows(rows)
    finally:
        spark.conf.set("spark.sql.session.timeZone", previous)
