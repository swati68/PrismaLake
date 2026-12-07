"""Analyze one run: Data Humanism measures per proxy group into PostgreSQL (ADR 2, 4, 5).

spark-submit analysis/run.py --config conf/<env>.yaml --run-id <id>
"""

from __future__ import annotations

import argparse
import json
from dataclasses import dataclass
from datetime import UTC, datetime

from pyspark import StorageLevel
from pyspark.sql import functions as sf
from pyspark.sql.types import TimestampType

from analysis.core import (
    count_slots_outside_pool,
    experience_by_english,
    information_loss,
    matcher_shift,
    score_range_overlap,
    visibility,
)
from analysis.proxy_groups import (
    ProxyEdges,
    assign_proxy_groups,
    check_edges_for_scale,
    merge_small_groups,
    resolve_profile_length_edges,
    select_pool,
    to_long,
)
from analysis.results import write_results
from common.cli import stage_argument_parser
from common.config import load_config
from common.evaluation import sample_jobs
from common.run_inputs import pinned_snapshot, run_tag, successful_matchers
from common.run_logging import log_run
from common.spark import create_spark
from common.tables import current_snapshot_id, match_commit, read_table

INPUT_TABLES = (
    "lake.candidates",
    "lake.jobs",
    "lake.candidate_features",
    "lake.job_features",
    "lake.matches",
    "lake.run_manifest",
)
_RUN_SCOPED = ("lake.candidate_features", "lake.job_features", "lake.matches", "lake.run_manifest")
_UTC_TEXT = "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"
CANDIDATES_FROM_FEATURES_EVENT = "features_event"
CANDIDATES_FROM_CURRENT = "current"
SYNTHETIC_MODEL_PREFIX = "synthetic-"
FIXTURE_RUN_PREFIX = "fixture-"


@dataclass(frozen=True)
class AnalysisOutcome:
    run_id: str
    input_snapshot_id: int | None
    pool_candidates: int
    rows_written: int


def analyze_run(spark, config: dict, run_id: str) -> AnalysisOutcome:
    """Compute every measure for the run and replace its rows in the analysis tables."""
    check_edges_for_scale(
        config["analysis"]["profile_length_edges"], int(config["scale"]["factor"])
    )
    snapshots, candidates_source = pin_snapshots(spark, config, run_id)
    matches_snapshot = snapshots["lake.matches"]
    with log_run(spark, config, run_id, "analyze", input_snapshot_id=matches_snapshot) as metrics:
        inputs = read_inputs(spark, config, run_id, snapshots)
        metrics.rows_in = inputs["lake.matches"].count()
        results, pool_candidates = compute_results(
            config, run_id, inputs, snapshots, candidates_source
        )
        metrics.rows_out = write_results(config, run_id, results)
    return AnalysisOutcome(run_id, matches_snapshot, pool_candidates, metrics.rows_out)


def pin_snapshots(spark, config: dict, run_id: str) -> tuple[dict, str]:
    """One snapshot per input, and where the lake.candidates snapshot came from (ADR 4 D2.2).

    The pool is the candidates the run's features read; every other input is
    pinned at its current snapshot.
    """
    snapshots = {logical: current_snapshot_id(spark, config, logical) for logical in INPUT_TABLES}
    manifest = read_input(spark, config, run_id, "lake.run_manifest", snapshots)
    snapshots["lake.candidates"], candidates_source = resolve_candidates_snapshot(
        manifest, snapshots["lake.candidates"]
    )
    for logical in ("lake.jobs", "lake.candidate_features", "lake.job_features"):
        pin = pinned_snapshot(spark, config, logical, run_id)
        if pin is not None:
            snapshots[logical] = pin
    return snapshots, candidates_source


def resolve_candidates_snapshot(
    manifest, current_snapshot_id: int | None
) -> tuple[int | None, str]:
    """The run's latest succeeded features event's raw candidates snapshot, else the current one.

    Events that finish at the same instant resolve to the larger snapshot ID.
    The features event records the lake.candidates snapshot it read
    (docs/run-lifecycle.md 5.2). One row reaches the driver.
    """
    latest = (
        manifest.where(
            (sf.col("stage") == "features")
            & (sf.col("status") == "SUCCEEDED")
            & sf.col("input_snapshot_id").isNotNull()
        )
        .orderBy(sf.col("finished_at").desc(), sf.col("input_snapshot_id").desc())
        .select("input_snapshot_id")
        .limit(1)
        .collect()
    )
    if latest:
        return latest[0]["input_snapshot_id"], CANDIDATES_FROM_FEATURES_EVENT
    return current_snapshot_id, CANDIDATES_FROM_CURRENT


def read_inputs(spark, config: dict, run_id: str, snapshots: dict) -> dict:
    """Every input at its pinned snapshot."""
    return {
        logical: read_input(spark, config, run_id, logical, snapshots) for logical in INPUT_TABLES
    }


def read_input(spark, config: dict, run_id: str, logical: str, snapshots: dict):
    """One input at its pinned snapshot; a run-scoped table keeps only the run's rows."""
    table = read_table(spark, config, logical, snapshot_id=snapshots[logical])
    if logical in _RUN_SCOPED:
        table = table.where(sf.col("run_id") == sf.lit(run_id))
    return table


def compute_results(
    config: dict, run_id: str, inputs: dict, snapshots: dict, candidates_source: str
):
    """All result rows by table, and the pool size. Every collected frame is bounded."""
    settings = config["analysis"]
    features = inputs["lake.candidate_features"]
    matches = inputs["lake.matches"]
    pool = select_pool(inputs["lake.candidates"])
    profile_length_edges, edges_source = resolve_profile_length_edges(
        settings["profile_length_edges"],
        features,
        pool,
        relative_error=settings["quantile_relative_error"],
        min_size=settings["min_group_size"],
    )
    edges = ProxyEdges(
        experience=tuple(float(edge) for edge in settings["experience_edges"]),
        profile_length=profile_length_edges,
        category_min_share=settings["category_min_share"],
    )
    grouped = assign_proxy_groups(inputs["lake.candidates"], features, edges).persist(
        StorageLevel.MEMORY_AND_DISK
    )
    long_groups, suppressed = merge_small_groups(
        to_long(grouped), min_size=settings["min_group_size"]
    )
    long_groups = long_groups.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        loss_summary, loss_histogram = information_loss(
            long_groups,
            features,
            bin_width=settings["loss_bin_width"],
            relative_error=settings["quantile_relative_error"],
        )
        per_group = {
            "prismalake.analysis_information_loss": loss_summary,
            "prismalake.analysis_loss_histogram": loss_histogram,
            "prismalake.analysis_visibility": visibility(long_groups, matches, inputs["lake.jobs"]),
            "prismalake.analysis_matcher_shift": compare_matchers(
                config, inputs, long_groups, run_id
            ),
        }
        results = {logical: collect_rows(frame, run_id) for logical, frame in per_group.items()}
        results["prismalake.analysis_score_range_overlap"] = collect_rows(
            score_range_overlap(matches), run_id
        )
        results["prismalake.analysis_experience_by_english"] = collect_rows(
            experience_by_english(grouped, min_size=settings["min_group_size"]), run_id
        )
        results["prismalake.analysis_suppressed_groups"] = [
            {**row, "run_id": run_id} for row in suppressed
        ]
        results["prismalake.analysis_stage_timings"] = collect_rows(
            inputs["lake.run_manifest"], run_id
        )
        pool_candidates = pool.count()
        versions = model_versions(features)
        results["prismalake.analysis_runs"] = [
            {
                "run_id": run_id,
                "analyzed_at": datetime.now(UTC).isoformat(),
                **{
                    f"{logical.removeprefix('lake.')}_snapshot_id": snapshot
                    for logical, snapshot in snapshots.items()
                    if logical != "lake.job_features"
                },
                "candidates_snapshot_source": candidates_source,
                "model_version": ", ".join(versions) or None,
                "min_group_size": settings["min_group_size"],
                "category_min_share": settings["category_min_share"],
                "loss_bin_width": settings["loss_bin_width"],
                "quantile_relative_error": settings["quantile_relative_error"],
                "experience_edges": ", ".join(f"{edge:g}" for edge in edges.experience),
                **dict(
                    zip(
                        (
                            "profile_length_edge_25",
                            "profile_length_edge_50",
                            "profile_length_edge_75",
                        ),
                        profile_length_edges,
                        strict=True,
                    )
                ),
                "edges_source": edges_source,
                "pool_candidates": pool_candidates,
                "slots_outside_pool": count_slots_outside_pool(matches, pool),
                "is_synthetic": is_synthetic(int(config["scale"]["factor"]), versions, run_id),
            }
        ]
    finally:
        long_groups.unpersist()
        grouped.unpersist()
    return results, pool_candidates


def compare_matchers(config, inputs, long_groups, run_id):
    jobs = inputs["lake.jobs"].where(~sf.col("is_deleted")).select("job_id")
    feature_ids = inputs["lake.job_features"].select(sf.col("id").alias("job_id"))
    matches = inputs["lake.matches"]
    keyword_commit = (
        match_commit(matches.sparkSession, config, "lake.matches", f"{run_tag(run_id)}_keyword")
        or {}
    )
    limit = int(
        keyword_commit.get(
            "prismalake.baseline_job_sample", config["matching"]["baseline_job_sample"]
        )
    )
    cohort = sample_jobs(jobs.join(feature_ids, "job_id", "left_semi"), limit)
    completed = successful_matchers(inputs["lake.run_manifest"])
    return matcher_shift(
        long_groups,
        matches.join(cohort, "job_id", "left_semi"),
        completed_matchers=completed,
        available_matchers={row.matcher for row in matches.select("matcher").distinct().collect()},
    )


def collect_rows(frame, run_id: str) -> list[dict]:
    """Bring a bounded result to the driver as contract rows tagged with the run."""
    return [{**row.asDict(), "run_id": run_id} for row in _timestamps_as_utc_text(frame).collect()]


def _timestamps_as_utc_text(frame):
    """Format timestamps in Spark, whose session time zone is UTC, not in the driver's zone."""
    return frame.select(
        *[
            sf.date_format(field.name, _UTC_TEXT).alias(field.name)
            if isinstance(field.dataType, TimestampType)
            else sf.col(field.name)
            for field in frame.schema.fields
        ]
    )


def model_versions(features) -> list[str]:
    """The run's distinct non-null feature model versions, sorted; one expected, a handful at most."""
    distinct = (
        features.where(sf.col("model_version").isNotNull()).select("model_version").distinct()
    )
    return sorted(row[0] for row in distinct.collect())


def is_synthetic(scale_factor: int, versions: list[str | None], run_id: str) -> bool:
    """Synthetic unless shown real: never reported as a finding (ADR 5 D6).

    A 10x/100x run, a run without a model version, a run over synthetic-
    features, or a fixture- run is synthetic.
    """
    stated = [version for version in versions if version is not None]
    return (
        scale_factor > 1
        or not stated
        or any(version.startswith(SYNTHETIC_MODEL_PREFIX) for version in stated)
        or run_id.startswith(FIXTURE_RUN_PREFIX)
    )


def parse_arguments(argv=None) -> argparse.Namespace:
    return stage_argument_parser(__doc__.splitlines()[0]).parse_args(argv)


def main(argv=None) -> None:
    arguments = parse_arguments(argv)
    config = load_config(arguments.config)
    spark = create_spark(config, f"PrismaLake analyze {arguments.run_id}")
    try:
        outcome = analyze_run(spark, config, arguments.run_id)
    finally:
        spark.stop()
    print(
        json.dumps(
            {
                "run_id": outcome.run_id,
                "input_snapshot_id": outcome.input_snapshot_id,
                "pool_candidates": outcome.pool_candidates,
                "rows_written": outcome.rows_written,
            }
        )
    )


if __name__ == "__main__":
    main()
