"""Analysis measures on small hand-built frames."""

import pytest

from analysis.core import (
    MissingMatcherError,
    count_slots_outside_pool,
    drop_groups,
    experience_by_english,
    information_loss,
    matcher_shift,
    score_range_overlap,
    small_groups,
    visibility,
)

LONG_SCHEMA = "candidate_id string, proxy string, proxy_group string"


@pytest.fixture
def long_groups(spark):
    def build(rows: list[tuple[str, str, str]]):
        return spark.createDataFrame(rows, LONG_SCHEMA)

    return build


def by_group(frame, *keys: str) -> dict:
    return {tuple(row[key] for key in keys): row.asDict() for row in frame.collect()}


def test_loss_quantiles_per_proxy_group(frame, long_groups):
    groups = long_groups([(c, "experience", "junior") for c in ("a", "b", "c")])
    features = frame(
        "lake.candidate_features",
        [
            {"id": "a", "unmapped_text_ratio": 0.0},
            {"id": "b", "unmapped_text_ratio": 0.5},
            {"id": "c", "unmapped_text_ratio": 1.0},
        ],
    )
    summary, _ = information_loss(groups, features, bin_width=0.05, relative_error=0.001)
    row = by_group(summary, "proxy", "proxy_group")[("experience", "junior")]
    assert row["candidates"] == 3
    assert row["missing_features"] == 0
    assert row["p50"] == 0.5
    assert row["mean"] == pytest.approx(0.5)


def test_ratio_one_falls_in_last_bin(frame, long_groups):
    groups = long_groups([("a", "experience", "junior"), ("b", "experience", "junior")])
    features = frame(
        "lake.candidate_features",
        [{"id": "a", "unmapped_text_ratio": 1.0}, {"id": "b", "unmapped_text_ratio": 0.15}],
    )
    _, histogram = information_loss(groups, features, bin_width=0.05, relative_error=0.001)
    assert sorted(row["bin_low"] for row in histogram.collect()) == [0.15, 0.95]


def test_missing_features_are_counted_not_dropped(frame, long_groups):
    groups = long_groups([("a", "experience", "junior"), ("b", "experience", "junior")])
    features = frame("lake.candidate_features", [{"id": "a", "unmapped_text_ratio": 0.2}])
    summary, histogram = information_loss(groups, features, bin_width=0.05, relative_error=0.001)
    row = by_group(summary, "proxy", "proxy_group")[("experience", "junior")]
    assert (row["candidates"], row["missing_features"]) == (2, 1)
    assert sum(row["candidates"] for row in histogram.collect()) == 1


def slots(frame, pairs: list[tuple[str, str, str]]):
    """lake.matches rows from (matcher, job_id, candidate_id), ranked in order per job."""
    ranks: dict[tuple[str, str], int] = {}
    rows = []
    for matcher, job_id, candidate_id in pairs:
        rank = ranks[(matcher, job_id)] = ranks.get((matcher, job_id), 0) + 1
        rows.append(
            {"matcher": matcher, "job_id": job_id, "candidate_id": candidate_id, "rank": rank}
        )
    return frame("lake.matches", rows)


def test_visibility_ratio_is_one_when_slots_match_pool(frame, long_groups):
    groups = long_groups([("a", "experience", "junior"), ("b", "experience", "senior")])
    matches = slots(frame, [("lsh", "j1", "a"), ("lsh", "j1", "b")])
    result = by_group(visibility(groups, matches, frame("lake.jobs", [])), "matcher", "proxy_group")
    assert result[("lsh", "junior")]["visibility_ratio"] == pytest.approx(1.0)
    assert result[("lsh", "senior")]["visibility_ratio"] == pytest.approx(1.0)


def test_group_without_slots_has_ratio_zero(frame, long_groups):
    groups = long_groups([("a", "experience", "junior"), ("b", "experience", "senior")])
    matches = slots(frame, [("lsh", "j1", "a")])
    result = by_group(visibility(groups, matches, frame("lake.jobs", [])), "matcher", "proxy_group")
    assert result[("lsh", "senior")]["slots"] == 0
    assert result[("lsh", "senior")]["visibility_ratio"] == 0.0
    assert result[("lsh", "junior")]["visibility_ratio"] == pytest.approx(2.0)


def test_each_matcher_has_its_own_slots(frame, long_groups):
    groups = long_groups([("a", "experience", "junior"), ("b", "experience", "senior")])
    matches = slots(frame, [("lsh", "j1", "a"), ("keyword", "j1", "a"), ("keyword", "j2", "b")])
    result = visibility(groups, matches, frame("lake.jobs", [])).collect()
    for matcher in ("lsh", "keyword"):
        shares = [row["slot_share"] for row in result if row["matcher"] == matcher]
        assert sum(shares) == pytest.approx(1.0)
    keyed = {(row["matcher"], row["proxy_group"]): row["slots"] for row in result}
    assert keyed[("keyword", "senior")] == 1
    assert keyed[("lsh", "senior")] == 0


def test_category_compared_with_job_share(frame, long_groups):
    groups = long_groups([("a", "category", "Java"), ("b", "category", "QA")])
    jobs = frame(
        "lake.jobs",
        [
            {"job_id": "j1", "category": "Java"},
            {"job_id": "j2", "category": "Java"},
            {"job_id": "j3", "category": "Java"},
            {"job_id": "j4", "category": "QA"},
            {"job_id": "j5", "category": "QA", "is_deleted": True},
        ],
    )
    matches = slots(frame, [("lsh", "j1", "a"), ("lsh", "j4", "b")])
    result = by_group(visibility(groups, matches, jobs), "matcher", "proxy_group")
    assert result[("lsh", "Java")]["job_share"] == pytest.approx(0.75)
    assert result[("lsh", "QA")]["visibility_ratio_vs_jobs"] == pytest.approx(0.5 / 0.25)


def test_jobs_outside_candidate_categories_count_as_other(frame, long_groups):
    groups = long_groups([("a", "category", "Java"), ("b", "category", "other")])
    jobs = frame(
        "lake.jobs",
        [{"job_id": "j1", "category": "Java"}, {"job_id": "j2", "category": "Rare"}],
    )
    matches = slots(frame, [("lsh", "j1", "a")])
    result = by_group(visibility(groups, matches, jobs), "matcher", "proxy_group")
    assert result[("lsh", "other")]["job_share"] == pytest.approx(0.5)


def test_non_category_rows_have_no_job_share(frame, long_groups):
    groups = long_groups([("a", "experience", "junior")])
    matches = slots(frame, [("lsh", "j1", "a")])
    (row,) = visibility(groups, matches, frame("lake.jobs", [])).collect()
    assert row["job_share"] is None


def test_slots_of_deleted_candidates_are_counted_outside_pool(frame):
    pool = frame("lake.candidates", [{"candidate_id": "a"}])
    matches = slots(frame, [("lsh", "j1", "a"), ("lsh", "j1", "gone")])
    assert count_slots_outside_pool(matches, pool) == 1


def test_candidate_in_no_top_50_is_neither(frame, long_groups):
    groups = long_groups([("a", "experience", "junior"), ("b", "experience", "junior")])
    matches = slots(frame, [("lsh", "j1", "a"), ("keyword", "j1", "a")])
    (row,) = matcher_shift(groups, matches).collect()
    assert (row["pool_candidates"], row["in_both"], row["in_neither"]) == (2, 1, 1)


def test_semantic_only_and_keyword_only_counts(frame, long_groups):
    groups = long_groups([(c, "experience", "junior") for c in ("a", "b", "c")])
    matches = slots(
        frame,
        [("lsh", "j1", "a"), ("lsh", "j2", "a"), ("keyword", "j1", "b"), ("exact", "j1", "c")],
    )
    (row,) = matcher_shift(groups, matches).collect()
    assert (row["semantic_only"], row["keyword_only"], row["in_both"], row["in_neither"]) == (
        1,
        1,
        0,
        1,
    )


def test_missing_keyword_matcher_raises(frame, long_groups):
    groups = long_groups([("a", "experience", "junior")])
    with pytest.raises(MissingMatcherError, match="keyword"):
        matcher_shift(groups, slots(frame, [("lsh", "j1", "a")]))


def ranked(frame, ranges: list[tuple[float, float]], job_id: str = "j1", matcher: str = "lsh"):
    return frame(
        "lake.matches",
        [
            {
                "matcher": matcher,
                "job_id": job_id,
                "candidate_id": f"c{rank}",
                "rank": rank,
                "score_low": low,
                "score_high": high,
                "final_score": (low + high) / 2,
            }
            for rank, (low, high) in enumerate(ranges, start=1)
        ],
    )


def test_adjacent_ranges_overlap(frame):
    overlap = by_group(score_range_overlap(ranked(frame, [(0.8, 0.9), (0.7, 0.85)])), "rank")
    assert overlap[(1,)]["jobs_with_next"] == 1
    assert overlap[(1,)]["overlaps_next"] == 1
    assert overlap[(2,)]["overlaps_rank_1"] == 1
    assert overlap[(2,)]["jobs_with_next"] == 0


def test_touching_ranges_overlap(frame):
    overlap = by_group(score_range_overlap(ranked(frame, [(0.8, 0.9), (0.7, 0.8)])), "rank")
    assert overlap[(1,)]["overlaps_next"] == 1


def test_disjoint_ranges_do_not_overlap(frame):
    rows = [(0.8, 0.9), (0.5, 0.79), (0.4, 0.6)]
    overlap = by_group(score_range_overlap(ranked(frame, rows)), "rank")
    assert overlap[(1,)]["overlaps_next"] == 0
    assert overlap[(2,)]["overlaps_next"] == 1
    assert overlap[(3,)]["overlaps_rank_1"] == 0
    assert overlap[(3,)]["jobs"] == 1


def test_groups_under_min_size_are_suppressed_and_listed(long_groups, spark):
    rows = [(f"s{i}", "experience", "small") for i in range(19)]
    rows += [(f"k{i}", "experience", "kept") for i in range(20)]
    groups = long_groups(rows)
    suppressed = small_groups(groups, min_size=20)
    assert [(row["proxy_group"], row["pool_candidates"]) for row in suppressed.collect()] == [
        ("small", 19)
    ]
    result = spark.createDataFrame(
        [("experience", "small", 1), ("experience", "kept", 2)],
        "proxy string, proxy_group string, value int",
    )
    assert [row["proxy_group"] for row in drop_groups(result, suppressed).collect()] == ["kept"]


def wide(spark, rows: list[tuple[str, str]]):
    return spark.createDataFrame(
        [(f"c{i}", experience, english) for i, (experience, english) in enumerate(rows)],
        "candidate_id string, experience string, english_level string",
    )


def test_cross_is_empty_when_any_cell_is_small(spark):
    grouped = wide(spark, [("junior", "upper")] * 3 + [("senior", "upper")])
    assert experience_by_english(grouped, min_size=2).count() == 0


def test_cross_counts_every_cell(spark):
    grouped = wide(spark, [("junior", "upper")] * 2 + [("senior", "upper")] * 3)
    cells = by_group(experience_by_english(grouped, min_size=2), "experience", "english_level")
    assert cells[("senior", "upper")]["candidates"] == 3
