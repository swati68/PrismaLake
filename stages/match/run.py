"""Match stage: feature tables -> one (run_id, matcher) slice of lake.matches.

    spark-submit stages/match/run.py --config conf/<env>.yaml --run-id <id> [--matcher lsh]

``--matcher`` selects one strategy (one Airflow task each: match_lsh,
match_keyword, match_exact). Without it, all three run in turn, so the plain
root CLI still works. Each strategy replaces only its own slice in one commit
and appends its own manifest event.
"""

from __future__ import annotations

from datetime import UTC, datetime

from pyspark.sql import functions as sf

from common.cli import stage_argument_parser
from common.config import load_config
from common.run_logging import log_run
from common.spark import create_spark
from common.tables import current_snapshot_id, read_table, replace_rows
from stages.match.core import sample_jobs, score_and_rank, to_contract, validate_weights
from stages.match.matchers.registry import MATCHERS

INPUT_TABLES = ("lake.candidate_features", "lake.job_features", "lake.candidates", "lake.jobs")


def read_live_features(spark, config, run_id: str, snapshots: dict, entity: str):
    """This run's features joined to raw metadata; deleted entities are dropped."""
    id_col, experience_col = {
        "candidates": ("candidate_id", "experience_years"),
        "jobs": ("job_id", "experience_required"),
    }[entity]
    feature_table = "lake.candidate_features" if entity == "candidates" else "lake.job_features"
    features = read_table(spark, config, feature_table, snapshot_id=snapshots[feature_table]).where(
        sf.col("run_id") == run_id
    )
    raw = (
        read_table(spark, config, f"lake.{entity}", snapshot_id=snapshots[f"lake.{entity}"])
        .where(~sf.col("is_deleted"))
        .select(sf.col(id_col).alias("id"), experience_col)
    )
    return (
        features.join(raw, "id")
        .select(
            sf.col("id").alias(id_col),
            "skills",
            "extraction_confidence",
            "embedding",
            experience_col,
        )
        .persist()
    )


def run_matcher(spark, config, run_id: str, matcher, jobs, candidates, snapshot_id) -> None:
    settings = config["matching"]
    weights = validate_weights(settings.get("weights"))
    with log_run(
        spark, config, run_id, "match", input_snapshot_id=snapshot_id, matcher=matcher.name
    ) as metrics:
        matcher_jobs = sample_jobs(jobs, settings.get("baseline_job_sample"))
        if not matcher.uses_job_sample:
            matcher_jobs = jobs
        pairs = matcher.generate_pairs(matcher_jobs, candidates, settings).persist()
        metrics.rows_in = pairs.count()
        ranked = score_and_rank(
            pairs,
            matcher_jobs,
            candidates,
            weights=weights,
            used=matcher.components,
            top_k=int(settings["top_k"]),
        )
        rows = to_contract(
            ranked,
            run_id=run_id,
            matcher=matcher.name,
            used=matcher.components,
            computed_at=datetime.now(UTC),
        )
        replace_rows(rows, config, "lake.matches", {"run_id": run_id, "matcher": matcher.name})
        metrics.rows_out = (
            read_table(spark, config, "lake.matches")
            .where((sf.col("run_id") == run_id) & (sf.col("matcher") == matcher.name))
            .count()
        )
        pairs.unpersist()


def main() -> None:
    parser = stage_argument_parser(__doc__)
    parser.add_argument("--matcher", choices=sorted(MATCHERS), help="Run one strategy only")
    args = parser.parse_args()
    config = load_config(args.config)
    selected = [MATCHERS[args.matcher]] if args.matcher else list(MATCHERS.values())
    spark = create_spark(config, f"PrismaLake match {args.run_id}")
    try:
        snapshots = {name: current_snapshot_id(spark, config, name) for name in INPUT_TABLES}
        jobs = read_live_features(spark, config, args.run_id, snapshots, "jobs")
        candidates = read_live_features(spark, config, args.run_id, snapshots, "candidates")
        if jobs.limit(1).count() == 0 or candidates.limit(1).count() == 0:
            raise SystemExit(f"No features for run {args.run_id}; run the features stage first")
        for matcher in selected:
            run_matcher(
                spark,
                config,
                args.run_id,
                matcher,
                jobs,
                candidates,
                snapshots["lake.candidate_features"],
            )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
