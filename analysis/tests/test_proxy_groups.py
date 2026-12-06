"""ADR 4 proxy groups: pool, labels and the edges rule."""

import pytest

from analysis.proxy_groups import (
    NOT_STATED,
    OTHER,
    PROXIES,
    MissingEdgesError,
    PoolTooSmallForEdgesError,
    ProxyEdges,
    assign_proxy_groups,
    compute_profile_length_edges,
    merge_small_groups,
    plan_group_merges,
    resolve_profile_length_edges,
    select_pool,
    to_long,
)

EDGES = ProxyEdges(
    experience=(1.0, 3.0, 5.0, 10.0), profile_length=(10, 20, 30), category_min_share=0.01
)


def labels(grouped, proxy: str) -> dict[str, str]:
    return {row["candidate_id"]: row[proxy] for row in grouped.collect()}


def test_experience_lower_edge_is_inclusive(frame):
    years = {"a": 0.99, "b": 1.0, "c": 2.99, "d": 3.0, "e": 10.0, "f": None}
    candidates = frame(
        "lake.candidates",
        [{"candidate_id": key, "experience_years": value} for key, value in years.items()],
    )
    grouped = assign_proxy_groups(candidates, frame("lake.candidate_features", []), EDGES)
    assert labels(grouped, "experience") == {
        "a": "under 1 year",
        "b": "1 to under 3 years",
        "c": "1 to under 3 years",
        "d": "3 to under 5 years",
        "e": "10 years or more",
        "f": NOT_STATED,
    }


def test_deleted_candidates_leave_the_pool(frame):
    candidates = frame(
        "lake.candidates",
        [{"candidate_id": "kept"}, {"candidate_id": "gone", "is_deleted": True}],
    )
    grouped = assign_proxy_groups(candidates, frame("lake.candidate_features", []), EDGES)
    assert [row["candidate_id"] for row in grouped.collect()] == ["kept"]


def test_small_categories_become_other(frame):
    rows = [{"candidate_id": f"a{i}", "category": "Java"} for i in range(100)]
    rows.append({"candidate_id": "b", "category": "Rare"})
    rows.append({"candidate_id": "c", "category": None})
    rows.append({"candidate_id": "d", "category": "  "})
    candidates = frame("lake.candidates", rows)
    grouped = labels(
        assign_proxy_groups(candidates, frame("lake.candidate_features", []), EDGES), "category"
    )
    assert grouped["a0"] == "Java"
    assert grouped["b"] == OTHER
    assert grouped["c"] == NOT_STATED
    assert grouped["d"] == NOT_STATED


def test_category_at_exactly_the_minimum_share_keeps_its_name(frame):
    rows = [{"candidate_id": f"a{i}", "category": "Java"} for i in range(99)]
    rows.append({"candidate_id": "b", "category": "Edge"})
    candidates = frame("lake.candidates", rows)
    grouped = labels(
        assign_proxy_groups(candidates, frame("lake.candidate_features", []), EDGES), "category"
    )
    assert grouped["b"] == "Edge"


def test_missing_feature_row_is_not_stated(frame):
    candidates = frame("lake.candidates", [{"candidate_id": "a"}, {"candidate_id": "b"}])
    features = frame("lake.candidate_features", [{"id": "a", "text_length": 15}])
    grouped = labels(assign_proxy_groups(candidates, features, EDGES), "profile_length")
    assert grouped == {"a": "second 25%", "b": NOT_STATED}


def test_profile_length_quartile_labels(frame):
    lengths = {"a": 9, "b": 10, "c": 25, "d": 31}
    candidates = frame("lake.candidates", [{"candidate_id": key} for key in lengths])
    features = frame(
        "lake.candidate_features",
        [{"id": key, "text_length": value} for key, value in lengths.items()],
    )
    grouped = labels(assign_proxy_groups(candidates, features, EDGES), "profile_length")
    assert grouped == {
        "a": "shortest 25%",
        "b": "second 25%",
        "c": "third 25%",
        "d": "longest 25%",
    }


def test_english_levels_are_kept_as_is(frame):
    candidates = frame(
        "lake.candidates",
        [
            {"candidate_id": "a", "english_level": "upper"},
            {"candidate_id": "b", "english_level": "no_english"},
            {"candidate_id": "c"},
        ],
    )
    grouped = labels(
        assign_proxy_groups(candidates, frame("lake.candidate_features", []), EDGES),
        "english_level",
    )
    assert grouped == {"a": "upper", "b": "no_english", "c": NOT_STATED}


def test_to_long_gives_four_rows_per_candidate(frame):
    candidates = frame("lake.candidates", [{"candidate_id": "a"}])
    grouped = assign_proxy_groups(candidates, frame("lake.candidate_features", []), EDGES)
    rows = to_long(grouped).collect()
    assert sorted(row["proxy"] for row in rows) == sorted(PROXIES)
    assert {row["candidate_id"] for row in rows} == {"a"}


def pool_of(frame, count: int, deleted: tuple[str, ...] = ()):
    rows = [{"candidate_id": str(i)} for i in range(1, count + 1)]
    rows += [{"candidate_id": key, "is_deleted": True} for key in deleted]
    return select_pool(frame("lake.candidates", rows))


def test_compute_profile_length_edges_returns_quartiles(frame):
    features = frame(
        "lake.candidate_features",
        [{"id": str(i), "text_length": i} for i in range(1, 101)],
    )
    assert compute_profile_length_edges(features, pool_of(frame, 100), 0.001, min_size=20) == (
        25,
        50,
        75,
    )


def test_deleted_candidates_do_not_move_the_edges(frame):
    rows = [{"id": str(i), "text_length": i} for i in range(1, 101)]
    rows += [{"id": f"gone{i}", "text_length": 1_000_000} for i in range(50)]
    features = frame("lake.candidate_features", rows)
    pool = pool_of(frame, 100, deleted=tuple(f"gone{i}" for i in range(50)))
    assert compute_profile_length_edges(features, pool, 0.001, min_size=20) == (25, 50, 75)


def test_edges_are_not_computed_from_a_pool_below_the_minimum(frame):
    """A quartile of fewer than min_size lengths would publish single candidates' lengths."""
    features = frame(
        "lake.candidate_features", [{"id": str(i), "text_length": i} for i in range(1, 20)]
    )
    with pytest.raises(PoolTooSmallForEdgesError, match="profile_length_edges"):
        compute_profile_length_edges(features, pool_of(frame, 19), 0.001, min_size=20)


def test_configured_edges_win(frame):
    edges, source = resolve_profile_length_edges(
        [10, 20, 30],
        frame("lake.candidate_features", []),
        pool_of(frame, 0),
        relative_error=0.001,
        scale_factor=1,
        min_size=20,
    )
    assert (edges, source) == ((10, 20, 30), "config")


def test_missing_edges_are_computed_at_1x(frame):
    features = frame(
        "lake.candidate_features", [{"id": str(i), "text_length": i} for i in range(1, 101)]
    )
    edges, source = resolve_profile_length_edges(
        None,
        features,
        pool_of(frame, 100),
        relative_error=0.001,
        scale_factor=1,
        min_size=20,
    )
    assert (edges, source) == ((25, 50, 75), "computed")


def test_scale_run_without_edges_fails(frame):
    with pytest.raises(MissingEdgesError, match="profile_length_edges"):
        resolve_profile_length_edges(
            None,
            frame("lake.candidate_features", []),
            pool_of(frame, 0),
            relative_error=0.001,
            scale_factor=10,
            min_size=20,
        )


def test_plan_keeps_every_group_at_or_above_the_minimum():
    assert plan_group_merges({"a": 20, "b": 30}, min_size=20) == {"a": "a", "b": "b"}


def test_plan_merges_one_small_group_into_a_large_other():
    plan = plan_group_merges({"a": 30, OTHER: 25, "c": 5}, min_size=20)
    assert plan == {"a": "a", OTHER: OTHER, "c": OTHER}


def test_plan_merges_small_groups_together_when_they_reach_the_minimum():
    plan = plan_group_merges({"a": 40, "b": 12, "c": 9}, min_size=20)
    assert plan == {"a": "a", "b": OTHER, "c": OTHER}


def test_plan_merges_the_smallest_shown_group_when_other_stays_small():
    # "d" alone in other would show its own size; "b" (smallest shown) joins it.
    plan = plan_group_merges({"a": 40, "b": 25, "c": 30, "d": 5}, min_size=20)
    assert plan == {"a": "a", "b": OTHER, "c": "c", "d": OTHER}


def test_plan_merges_a_shown_group_into_a_small_existing_other():
    plan = plan_group_merges({OTHER: 3, "a": 40, "b": 22}, min_size=20)
    assert plan == {OTHER: OTHER, "a": "a", "b": OTHER}


def test_plan_leaves_out_a_proxy_that_cannot_reach_the_minimum():
    assert plan_group_merges({"a": 10, OTHER: 5}, min_size=20) == {"a": None, OTHER: None}


def test_merge_small_groups_relabels_rows_and_lists_hidden_groups(spark):
    rows = [(f"a{i}", "experience", "a") for i in range(25)]
    rows += [(f"b{i}", "experience", "b") for i in range(10)]
    rows += [(f"c{i}", "experience", "c") for i in range(12)]
    rows += [(f"x{i}", "category", "x") for i in range(5)]
    long_groups = spark.createDataFrame(
        rows, "candidate_id string, proxy string, proxy_group string"
    )
    shown, suppressed = merge_small_groups(long_groups, min_size=20)
    sizes = {
        (row["proxy"], row["proxy_group"]): row["count"]
        for row in shown.groupBy("proxy", "proxy_group").count().collect()
    }
    assert sizes == {("experience", "a"): 25, ("experience", OTHER): 22}
    assert sorted(suppressed, key=lambda row: row["proxy_group"]) == [
        {"proxy": "experience", "proxy_group": "b", "is_left_out": False},
        {"proxy": "experience", "proxy_group": "c", "is_left_out": False},
        {"proxy": "category", "proxy_group": "x", "is_left_out": True},
    ]
