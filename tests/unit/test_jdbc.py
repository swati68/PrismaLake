import pytest

from common.jdbc import jdbc_options, jdbc_partition_predicates


def test_fetchsize_is_configurable_per_role():
    settings = {
        "jdbc_url": "jdbc:postgresql://postgres/test",
        "user": "reader",
        "password": "fake",
        "sslmode": "disable",
    }
    config = {
        "postgres": {"source": {**settings, "jdbc": {"fetchsize": "256"}}, "serving": settings}
    }
    assert jdbc_options(config, "source")["fetchsize"] == "256"
    assert jdbc_options(config, "serving")["fetchsize"] == "1000"


@pytest.mark.parametrize("count", [0, -1, True, "2.5", "1; SELECT 1"])
def test_invalid_partition_count_is_rejected(count):
    with pytest.raises(ValueError, match="num_partitions"):
        jdbc_partition_predicates({"jdbc": {"num_partitions": count}}, "candidate_id")


@pytest.mark.parametrize("column", ["a.b", "id; SELECT 1", "url=jdbc:other"])
def test_partition_input_cannot_inject_options_or_sql(column):
    with pytest.raises(ValueError):
        jdbc_partition_predicates({"jdbc": {"num_partitions": 4}}, column)
