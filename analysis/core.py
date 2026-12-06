"""Data Humanism measures per proxy group (PLAN §10, ADR 4, ADR 5).

Pure DataFrame transformations. Inputs are the run's rows; outputs have one row
per proxy group, matcher or rank, so their size never grows with the data.
Reading and writing tables lives in run.py and results.py.
"""

from __future__ import annotations

from pyspark.sql import Column, Window
from pyspark.sql import functions as sf

from analysis.proxy_groups import NOT_STATED, OTHER

_LOSS_QUANTILES = {"p10": 0.1, "p25": 0.25, "p50": 0.5, "p75": 0.75, "p90": 0.9}
_GROUP_KEYS = ("proxy", "proxy_group")
SEMANTIC_MATCHER = "lsh"
KEYWORD_MATCHER = "keyword"


class MissingMatcherError(ValueError):
    """The run has no rows for a matcher the comparison needs."""

    def __init__(self, matcher: str):
        super().__init__(f"lake.matches has no rows for matcher '{matcher}' in this run")


def information_loss(long_groups, features, *, bin_width: float, relative_error: float):
    """unmapped_text_ratio per proxy group: (summary with quantiles, histogram counts).

    A candidate without a feature row stays in `candidates` and is counted in
    `missing_features`; it has no ratio, so it is in no quantile or bin.
    """
    ratios = long_groups.join(
        features.select(sf.col("id").alias("candidate_id"), "unmapped_text_ratio"),
        "candidate_id",
        "left",
    )
    ratio = sf.col("unmapped_text_ratio")
    quantiles = sf.percentile_approx(
        ratio, list(_LOSS_QUANTILES.values()), int(round(1 / relative_error))
    )
    summary = (
        ratios.groupBy(*_GROUP_KEYS)
        .agg(
            sf.count(sf.lit(1)).alias("candidates"),
            sf.count_if(ratio.isNull()).alias("missing_features"),
            quantiles.alias("quantiles"),
            sf.avg(ratio).alias("mean"),
        )
        .select(
            *_GROUP_KEYS,
            "candidates",
            "missing_features",
            *[sf.col("quantiles")[index].alias(name) for index, name in enumerate(_LOSS_QUANTILES)],
            "mean",
        )
    )
    bin_count = int(round(1 / bin_width))
    # Round before floor: 0.15 / 0.05 is 2.999... in floating point, not 3.
    bin_index = sf.least(sf.floor(sf.round(ratio / bin_width, 9)), sf.lit(bin_count - 1))
    histogram = (
        ratios.where(ratio.isNotNull())
        .groupBy(*_GROUP_KEYS, sf.round(bin_index * bin_width, 6).alias("bin_low"))
        .agg(sf.count(sf.lit(1)).alias("candidates"))
    )
    return summary, histogram


def visibility(long_groups, matches, jobs):
    """Each proxy group's share of top-50 slots against its pool share, per matcher.

    For the category proxy, also against its share of non-deleted jobs (ADR 4 D3).
    Groups with no slots appear with zero slots.
    """
    pool = _pool_shares(long_groups)
    slots = (
        matches.join(long_groups, "candidate_id")
        .groupBy("matcher", *_GROUP_KEYS)
        .agg(sf.count(sf.lit(1)).alias("slots"))
    )
    matchers = matches.select("matcher").distinct()
    slot_count = sf.coalesce(sf.col("slots"), sf.lit(0))
    shares = (
        matchers.crossJoin(pool)
        .join(slots, ["matcher", *_GROUP_KEYS], "left")
        .withColumn("slots", slot_count)
        .withColumn("slot_share", _share_within(sf.col("slots"), "matcher", "proxy"))
        .withColumn("visibility_ratio", sf.col("slot_share") / sf.col("pool_share"))
    )
    with_jobs = shares.join(_category_job_shares(long_groups, jobs), list(_GROUP_KEYS), "left")
    return with_jobs.withColumn(
        "visibility_ratio_vs_jobs", sf.col("slot_share") / sf.col("job_share")
    ).select(
        "matcher",
        *_GROUP_KEYS,
        "pool_candidates",
        "pool_share",
        "slots",
        "slot_share",
        "visibility_ratio",
        "job_share",
        "visibility_ratio_vs_jobs",
    )


def count_slots_outside_pool(matches, pool) -> int:
    """Top-50 slots held by candidates outside the pool, such as deleted ones."""
    return matches.join(pool.select("candidate_id"), "candidate_id", "left_anti").count()


def matcher_shift(long_groups, matches, *, semantic=SEMANTIC_MATCHER, keyword=KEYWORD_MATCHER):
    """Per proxy group: candidates in some top 50 of both matchers, only one, or neither."""
    present = {row["matcher"] for row in matches.select("matcher").distinct().collect()}
    for matcher in (semantic, keyword):
        if matcher not in present:
            raise MissingMatcherError(matcher)
    visible = matches.groupBy("candidate_id").agg(
        sf.max(sf.col("matcher") == semantic).alias("is_semantic"),
        sf.max(sf.col("matcher") == keyword).alias("is_keyword"),
    )
    is_semantic = sf.coalesce(sf.col("is_semantic"), sf.lit(False))
    is_keyword = sf.coalesce(sf.col("is_keyword"), sf.lit(False))
    return (
        long_groups.join(visible, "candidate_id", "left")
        .groupBy(*_GROUP_KEYS)
        .agg(
            sf.count(sf.lit(1)).alias("pool_candidates"),
            sf.count_if(is_semantic & is_keyword).alias("in_both"),
            sf.count_if(is_semantic & ~is_keyword).alias("semantic_only"),
            sf.count_if(~is_semantic & is_keyword).alias("keyword_only"),
            sf.count_if(~is_semantic & ~is_keyword).alias("in_neither"),
        )
    )


def score_range_overlap(matches):
    """Per matcher and rank: jobs whose range overlaps the next rank's and rank 1's (ADR 5 D4).

    Each window holds one job's ranked list, at most 50 rows, at any data size.
    """
    ranking = Window.partitionBy("matcher", "job_id").orderBy("rank")
    low, high = sf.col("score_low"), sf.col("score_high")
    next_low, next_high = sf.lead(low).over(ranking), sf.lead(high).over(ranking)
    top_low, top_high = sf.first(low).over(ranking), sf.first(high).over(ranking)
    pairs = matches.select(
        "matcher",
        "rank",
        next_low.isNotNull().alias("has_next"),
        _ranges_overlap(low, high, next_low, next_high).alias("is_next_overlap"),
        _ranges_overlap(low, high, top_low, top_high).alias("is_top_overlap"),
    )
    return pairs.groupBy("matcher", "rank").agg(
        sf.count(sf.lit(1)).alias("jobs"),
        sf.count_if(sf.col("has_next")).alias("jobs_with_next"),
        sf.count_if(sf.coalesce(sf.col("is_next_overlap"), sf.lit(False))).alias("overlaps_next"),
        sf.count_if(sf.col("is_top_overlap")).alias("overlaps_rank_1"),
    )


def experience_by_english(grouped, *, min_size: int):
    """The one cross (ADR 4 D2.6): candidates per cell, or no rows if any cell is small."""
    cells = grouped.groupBy("experience", "english_level").agg(
        sf.count(sf.lit(1)).alias("candidates")
    )
    smallest = sf.min("candidates").over(Window.partitionBy())
    return (
        cells.withColumn("smallest", smallest)
        .where(sf.col("smallest") >= min_size)
        .drop("smallest")
    )


def small_groups(long_groups, *, min_size: int):
    """Proxy groups below the minimum size; hidden from every result (ADR 4 D2.5)."""
    return (
        long_groups.groupBy(*_GROUP_KEYS)
        .agg(sf.count(sf.lit(1)).alias("pool_candidates"))
        .where(sf.col("pool_candidates") < min_size)
    )


def drop_groups(result, suppressed):
    """Remove the suppressed proxy groups' rows from a per-group result."""
    return result.join(suppressed.select(*_GROUP_KEYS), list(_GROUP_KEYS), "left_anti")


def _ranges_overlap(low_a: Column, high_a: Column, low_b: Column, high_b: Column) -> Column:
    """Closed ranges overlap when each starts before the other ends; touching ends overlap."""
    return (low_a <= high_b) & (low_b <= high_a)


def _pool_shares(long_groups):
    return (
        long_groups.groupBy(*_GROUP_KEYS)
        .agg(sf.count(sf.lit(1)).alias("pool_candidates"))
        .withColumn("pool_share", _share_within(sf.col("pool_candidates"), "proxy"))
    )


def _share_within(count: Column, *partition: str) -> Column:
    """A row's share of its partition's total; applied to bounded aggregates only."""
    return count / sf.sum(count).over(Window.partitionBy(*partition))


def _category_job_shares(long_groups, jobs):
    """Non-deleted jobs per candidate category group; unknown categories count as OTHER."""
    named = (
        long_groups.where(
            (sf.col("proxy") == "category") & ~sf.col("proxy_group").isin(NOT_STATED, OTHER)
        )
        .select(sf.col("proxy_group").alias("category"), sf.lit(True).alias("is_named"))
        .distinct()
    )
    category = sf.col("category")
    group = (
        sf.when(category.isNull() | (sf.trim(category) == ""), sf.lit(NOT_STATED))
        .when(sf.col("is_named"), category)
        .otherwise(sf.lit(OTHER))
    )
    return (
        jobs.where(~sf.col("is_deleted"))
        .join(named, "category", "left")
        .groupBy(group.alias("proxy_group"))
        .agg(sf.count(sf.lit(1)).alias("jobs"))
        .withColumn("job_share", _share_within(sf.col("jobs")))
        .select(sf.lit("category").alias("proxy"), "proxy_group", "job_share")
    )
