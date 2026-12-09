import pytest

from common.jdbc import connect
from scripts.benchmark_postgres import b1, b5, pgvector_query, vector_literal

pytestmark = pytest.mark.integration


def test_exact_pgvector_order_and_sort_memory(config):
    query = vector_literal([1, 0, 0], 3)
    vectors = [
        ("same-a", query),
        ("same-b", query),
        *[(f"other-{i:02}", vector_literal([0, 1, 0], 3)) for i in range(60)],
    ]
    with connect(config, "bootstrap") as connection:
        result = b1(connection, 3, [None, 100], lambda: iter(vectors), query, 1, 0)
        assert [case["status"] for case in result["cases"]] == ["measured", "insufficient_input"]
        [measurement] = result["measurements"]
        assert measurement["result_rows"] == 50
        assert measurement["execution_ms"] >= 0
        assert measurement["sort"][0]["space_kib"] > 0

        # The last insufficient case still staged the exact same input.
        namespace = connection.execute(
            "SELECT nspname FROM pg_namespace JOIN pg_extension ON pg_namespace.oid = extnamespace "
            "WHERE extname = 'vector'"
        ).fetchone()[0]
        ranked = connection.execute(pgvector_query(namespace, 3), (query,)).fetchall()
        assert ranked[:3] == [("same-a", 0), ("same-b", 0), ("other-00", 1)]
        assert len(ranked) == 50


def test_latest_view_latency_records_hits_separately_from_misses(config, loaded_fixtures):
    job = loaded_fixtures["prismalake.matches"][0]["job_id"]
    with connect(config, "serving") as connection:
        result = b5(connection, config, 2, [job, "absent-job"], 2, 1)
    assert result["published_run_id"] == "fixture-v1"
    assert result["published_row_count"] == len(loaded_fixtures["prismalake.matches"])
    assert result["queries_with_rows"] == 2
    assert result["p99_hit_ms"] >= result["median_hit_ms"]
    assert result["representative_plan"]["nodes"]
    assert job not in str(result["representative_plan"])
    assert len(result["measurements"]) == 4
    assert [row["result_rows"] > 0 for row in result["measurements"]] == [True, True, False, False]
    assert all(row["client_ms"] >= 0 for row in result["measurements"])


def test_b1_does_not_measure_a_short_input_as_full(config):
    query = vector_literal([1, 0, 0], 3)
    with connect(config, "bootstrap") as connection:
        report = b1(
            connection,
            3,
            [None],
            lambda: iter([("candidate", query)]),
            query,
            1,
            0,
            expected_full=2,
        )
    assert report["cases"] == [
        {"requested_candidates": "full", "candidate_rows": 1, "status": "insufficient_input"}
    ]
    assert report["measurements"] == []


def test_b5_checks_pinned_run_before_measuring(config):
    with (
        connect(config, "serving") as connection,
        pytest.raises(ValueError, match="does not expose the expected published run ID"),
    ):
        b5(connection, config, 1, [], 1, 0, expected_run_id="unpublished-test-run")
