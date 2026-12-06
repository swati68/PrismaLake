"""ADR 4 proxy groups: pool, labels and the edges rule."""

import pytest

from analysis.proxy_groups import (
    NOT_STATED,
    OTHER,
    PROXIES,
    MissingEdgesError,
    ProxyEdges,
    assign_proxy_groups,
    compute_profile_length_edges,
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
    assert compute_profile_length_edges(features, pool_of(frame, 100), 0.001) == (25, 50, 75)


def test_deleted_candidates_do_not_move_the_edges(frame):
    rows = [{"id": str(i), "text_length": i} for i in range(1, 101)]
    rows += [{"id": f"gone{i}", "text_length": 1_000_000} for i in range(50)]
    features = frame("lake.candidate_features", rows)
    pool = pool_of(frame, 100, deleted=tuple(f"gone{i}" for i in range(50)))
    assert compute_profile_length_edges(features, pool, 0.001) == (25, 50, 75)


def test_configured_edges_win(frame):
    edges, source = resolve_profile_length_edges(
        [10, 20, 30],
        frame("lake.candidate_features", []),
        pool_of(frame, 0),
        relative_error=0.001,
        scale_factor=1,
    )
    assert (edges, source) == ((10, 20, 30), "config")


def test_missing_edges_are_computed_at_1x(frame):
    features = frame(
        "lake.candidate_features", [{"id": str(i), "text_length": i} for i in range(1, 101)]
    )
    edges, source = resolve_profile_length_edges(
        None, features, pool_of(frame, 100), relative_error=0.001, scale_factor=1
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
        )
