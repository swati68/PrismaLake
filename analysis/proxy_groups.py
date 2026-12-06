"""Assign every pool candidate to one proxy group per proxy (ADR 4).

Pure DataFrame transformations: narrow per-row labels, one small category count
joined back, and one join with the run's candidate features. Nothing that grows
with the pool reaches the driver.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from itertools import pairwise

from pyspark.sql import Column
from pyspark.sql import functions as sf

PROXIES = ("experience", "category", "profile_length", "english_level")
NOT_STATED = "not stated"
OTHER = "other"
PROFILE_LENGTH_GROUPS = ("shortest 25%", "second 25%", "third 25%", "longest 25%")
EDGES_FROM_CONFIG = "config"
EDGES_COMPUTED = "computed"
_QUARTILES = (0.25, 0.5, 0.75)


class MissingEdgesError(ValueError):
    """A scale run has no stored 1x profile-length edges (ADR 4 D5)."""

    def __init__(self, scale_factor: int):
        super().__init__(
            f"analysis.profile_length_edges must be set for a {scale_factor}x run; "
            "copy the 1x values into conf/base.yaml (ADR 4 D5)"
        )


class PoolTooSmallForEdgesError(ValueError):
    """Quartiles of fewer than min_size lengths would publish single candidates' lengths (ADR 4 D2.5)."""

    def __init__(self, lengths: int, min_size: int):
        super().__init__(
            f"Cannot compute profile_length_edges from {lengths} text lengths; at least "
            f"{min_size} are needed, or set analysis.profile_length_edges in config"
        )


@dataclass(frozen=True)
class ProxyEdges:
    experience: tuple[float, ...]
    profile_length: tuple[int, int, int]
    category_min_share: float


def select_pool(candidates):
    """The pool: candidates in the snapshot that are not deleted (ADR 4 D2.2)."""
    return candidates.where(~sf.col("is_deleted"))


def compute_profile_length_edges(
    features, pool, relative_error: float, *, min_size: int
) -> tuple[int, int, int]:
    """Quartiles of the pool's text_length (ADR 4 D5), from Spark's mergeable quantile summaries.

    Deleted candidates' feature rows are left out by a semi join on the pool's
    IDs. A pool with fewer than min_size lengths is refused, because each edge
    is one candidate's length. Four numbers reach the driver.
    """
    pool_ids = pool.select(sf.col("candidate_id").alias("id"))
    pool_features = features.join(pool_ids, "id", "left_semi")
    lengths = pool_features.where(sf.col("text_length").isNotNull()).count()
    if lengths < min_size:
        raise PoolTooSmallForEdgesError(lengths, min_size)
    edges = pool_features.approxQuantile("text_length", list(_QUARTILES), relative_error)
    if len(edges) != len(_QUARTILES):
        raise ValueError("Cannot compute profile-length edges: no text_length values")
    return tuple(int(edge) for edge in edges)


def check_edges_for_scale(configured, scale_factor: int) -> None:
    """A 10x or 100x run needs the stored 1x edges; checked before reading data (ADR 4 D5)."""
    if configured is None and scale_factor > 1:
        raise MissingEdgesError(scale_factor)


def resolve_profile_length_edges(
    configured, features, pool, *, relative_error: float, scale_factor: int, min_size: int
) -> tuple[tuple[int, int, int], str]:
    """Use the stored 1x edges; compute them only for a 1x run without them (ADR 4 D5)."""
    check_edges_for_scale(configured, scale_factor)
    if configured is not None:
        return _validated_edges(configured), EDGES_FROM_CONFIG
    return (
        compute_profile_length_edges(features, pool, relative_error, min_size=min_size),
        EDGES_COMPUTED,
    )


def assign_proxy_groups(candidates, features, edges: ProxyEdges):
    """One row per pool candidate: candidate_id and one proxy group label per proxy."""
    pool = select_pool(candidates)
    lengths = features.select(sf.col("id").alias("candidate_id"), "text_length")
    with_lengths = pool.join(lengths, "candidate_id", "left")
    return _with_category_groups(with_lengths, pool, edges.category_min_share).select(
        "candidate_id",
        _experience_group(edges.experience).alias("experience"),
        "category",
        _profile_length_group(edges.profile_length).alias("profile_length"),
        _stated_or(sf.col("english_level")).alias("english_level"),
    )


def to_long(grouped):
    """Unpivot to candidate_id, proxy, proxy_group: four rows per candidate, no shuffle."""
    pairs = ", ".join(f"'{proxy}', {proxy}" for proxy in PROXIES)
    return grouped.select(
        "candidate_id", sf.expr(f"stack({len(PROXIES)}, {pairs}) AS (proxy, proxy_group)")
    )


def plan_group_merges(sizes: Mapping[str, int], min_size: int) -> dict[str, str | None]:
    """The label each group of one proxy is shown under (ADR 4 D2.5).

    A group below min_size joins OTHER. While OTHER holds some candidates but
    fewer than min_size, the smallest shown group joins it too, so no hidden
    group's size is the difference of shown counts. If OTHER still cannot
    reach min_size, every group maps to None: the proxy is left out.
    """
    merged = {group for group, size in sizes.items() if size < min_size or group == OTHER}
    shown = {group: size for group, size in sizes.items() if group not in merged}
    other_size = sum(sizes[group] for group in merged)
    while 0 < other_size < min_size and shown:
        smallest = min(shown, key=lambda group: (shown[group], group))
        other_size += shown.pop(smallest)
        merged.add(smallest)
    if 0 < other_size < min_size:
        return dict.fromkeys(sizes)
    return {group: OTHER if group in merged else group for group in sizes}


def merge_small_groups(long_groups, *, min_size: int):
    """Relabel long_groups by each proxy's merge plan: (shown long groups, suppressed rows).

    Shown rows keep candidate_id, proxy and their shown proxy_group; a
    left-out proxy has no rows. A suppressed row names a hidden group and
    whether it was left out (otherwise merged into OTHER), never its size.
    Group sizes are a few rows per proxy; the plan joins back as a broadcast.
    """
    labels = [
        (proxy, group, shown_group)
        for proxy, sizes in _group_sizes(long_groups).items()
        for group, shown_group in plan_group_merges(sizes, min_size).items()
    ]
    plan = long_groups.sparkSession.createDataFrame(
        labels, "proxy string, proxy_group string, shown_group string"
    )
    shown = (
        long_groups.join(sf.broadcast(plan), ["proxy", "proxy_group"])
        .where(sf.col("shown_group").isNotNull())
        .select("candidate_id", "proxy", sf.col("shown_group").alias("proxy_group"))
    )
    suppressed = [
        {"proxy": proxy, "proxy_group": group, "is_left_out": shown_group is None}
        for proxy, group, shown_group in labels
        if shown_group != group
    ]
    return shown, suppressed


def _group_sizes(long_groups) -> dict[str, dict[str, int]]:
    """Candidates per proxy group, by proxy; bounded by the number of proxy groups."""
    sizes: dict[str, dict[str, int]] = {}
    for row in long_groups.groupBy("proxy", "proxy_group").count().collect():
        sizes.setdefault(row["proxy"], {})[row["proxy_group"]] = row["count"]
    return sizes


def _validated_edges(configured) -> tuple[int, int, int]:
    edges = tuple(int(edge) for edge in configured)
    if len(edges) != len(_QUARTILES) or list(edges) != sorted(edges):
        raise ValueError(f"profile_length_edges must be three ascending lengths, got {configured}")
    return edges


def _is_blank(column: Column) -> Column:
    return column.isNull() | (sf.trim(column) == "")


def _stated_or(column: Column) -> Column:
    return sf.when(_is_blank(column), sf.lit(NOT_STATED)).otherwise(column)


def _with_category_groups(frame, pool, min_share: float):
    """Keep categories holding at least min_share of the pool; the rest become OTHER."""
    pool_size = pool.count()
    kept = (
        pool.where(~_is_blank(sf.col("category")))
        .groupBy("category")
        .count()
        .where(sf.col("count") >= sf.lit(min_share * pool_size))
        .select("category", sf.lit(True).alias("is_kept_category"))
    )
    labeled = frame.join(kept, "category", "left")
    category_group = (
        sf.when(_is_blank(sf.col("category")), sf.lit(NOT_STATED))
        .when(sf.col("is_kept_category"), sf.col("category"))
        .otherwise(sf.lit(OTHER))
    )
    return labeled.withColumn("category", category_group)


def _experience_group(edges: tuple[float, ...]) -> Column:
    years = sf.col("experience_years")
    group = sf.when(years.isNull(), sf.lit(NOT_STATED)).when(
        years < edges[0], sf.lit(f"under {_years(edges[0])}")
    )
    for low, high in pairwise(edges):
        group = group.when(years < high, sf.lit(f"{low:g} to under {_years(high)}"))
    return group.otherwise(sf.lit(f"{_years(edges[-1])} or more"))


def _years(value: float) -> str:
    return f"{value:g} year" if value == 1 else f"{value:g} years"


def _profile_length_group(edges: tuple[int, int, int]) -> Column:
    length = sf.col("text_length")
    group = sf.when(length.isNull(), sf.lit(NOT_STATED))
    for edge, label in zip(edges, PROFILE_LENGTH_GROUPS[:-1], strict=True):
        group = group.when(length < edge, sf.lit(label))
    return group.otherwise(sf.lit(PROFILE_LENGTH_GROUPS[-1]))
