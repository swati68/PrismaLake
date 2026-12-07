"""Match stage: feature tables -> one (run_id, matcher) slice of lake.matches.

    spark-submit stages/match/run.py --config conf/<env>.yaml --run-id <id> [--matcher lsh]

``--matcher`` selects one matcher (one Airflow task each: match_lsh,
match_keyword, match_exact). Without it, all three run in turn, so the plain
root CLI still works. Each matcher replaces only its own slice in one commit
and appends its own manifest event.
"""

from __future__ import annotations

from datetime import UTC, datetime

from pyspark.sql import functions as sf

from common.cli import stage_argument_parser
from common.config import load_config
from common.evaluation import sample_jobs
from common.run_inputs import (
    features_completed,
    pin_snapshot,
    pinned_snapshot,
    run_manifest,
    run_tag,
    successful_matchers,
)
from common.run_logging import log_run
from common.spark import create_spark
from common.tables import current_snapshot_id, match_commit, read_table, replace_rows
from stages.match.core import score_and_rank, to_contract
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


def read_input_snapshots(spark, config, run_id, manifest):
    pins = {name: pinned_snapshot(spark, config, name, run_id) for name in INPUT_TABLES}
    if features_completed(manifest):
        if all(value is not None for value in pins.values()):
            ensure_configured_pins(config, pins)
            return pins
        if set(INPUT_TABLES) <= config["inputs"]["snapshots"].keys():
            return {
                name: pin_snapshot(spark, config, name, run_id, use_configured=True)
                for name in INPUT_TABLES
            }
        raise ValueError("Completed legacy features require four explicit inputs.snapshots")
    if config["environment"] != "local" or not is_fixture_run(spark, config, run_id):
        raise ValueError(f"Features for {run_id} have not completed")
    return {
        name: pin_snapshot(spark, config, name, run_id, use_configured=True)
        for name in INPUT_TABLES
    }


def ensure_configured_pins(config, pins):
    for name, configured in config["inputs"]["snapshots"].items():
        if name in pins and pins[name] != configured:
            raise ValueError(f"Configured snapshot for {name} conflicts with the features pin")


def is_fixture_run(spark, config, run_id):
    for name in INPUT_TABLES[:2]:
        rows = read_table(spark, config, name).where(sf.col("run_id") == run_id)
        versions = {row.model_version for row in rows.select("model_version").distinct().take(2)}
        if versions != {"synthetic-onehot-fixture-v1"}:
            return False
    return True


def write_matches(spark, config, run_id, matcher, jobs, candidates, marker, base_snapshot):
    settings = config["matching"]
    if matcher.uses_job_sample:
        jobs = sample_jobs(jobs, settings["baseline_job_sample"])
    if jobs.limit(1).count() and candidates.limit(1).count():
        pairs = matcher.generate_pairs(jobs, candidates, settings).persist()
        try:
            rows_in = pairs.count()
            ranked = score_and_rank(
                pairs,
                jobs,
                candidates,
                weights=settings["weights"],
                used=matcher.components,
                top_k=settings["top_k"],
            )
            rows = to_contract(
                ranked,
                run_id=run_id,
                matcher=matcher.name,
                used=matcher.components,
                computed_at=datetime.now(UTC),
            ).persist()
            try:
                rows_out = rows.count()
                commit_matches(
                    config, run_id, matcher.name, marker, rows, rows_in, rows_out, base_snapshot
                )
            finally:
                rows.unpersist()
        finally:
            pairs.unpersist()
    else:
        rows_in = rows_out = 0
        rows = read_table(spark, config, "lake.matches").limit(0)
        commit_matches(config, run_id, matcher.name, marker, rows, rows_in, rows_out, base_snapshot)
    return rows_in, rows_out


def commit_matches(config, run_id, matcher, marker, rows, rows_in, rows_out, base_snapshot):
    replace_rows(
        rows,
        config,
        "lake.matches",
        {"run_id": run_id, "matcher": matcher},
        base_snapshot=base_snapshot,
        summary={
            "prismalake.match_slice": marker,
            "prismalake.rows_in": rows_in,
            "prismalake.rows_out": rows_out,
            "prismalake.baseline_job_sample": config["matching"]["baseline_job_sample"],
        },
    )


def run_matcher(spark, config, run_id, matcher, jobs, candidates, snapshot_id) -> None:
    marker = f"{run_tag(run_id)}_{matcher.name}"
    with log_run(
        spark, config, run_id, "match", input_snapshot_id=snapshot_id, matcher=matcher.name
    ) as metrics:
        base_snapshot = current_snapshot_id(spark, config, "lake.matches")
        committed = match_commit(spark, config, "lake.matches", marker)
        if committed is None:
            metrics.rows_in, metrics.rows_out = write_matches(
                spark, config, run_id, matcher, jobs, candidates, marker, base_snapshot
            )
        else:
            metrics.rows_in = int(committed["prismalake.rows_in"])
            metrics.rows_out = int(committed["prismalake.rows_out"])


def run_matching(spark, config, run_id, selected):
    manifest = run_manifest(spark, config, run_id)
    completed = successful_matchers(manifest)
    pending = [matcher for matcher in selected if matcher.name not in completed]
    if not pending:
        return
    snapshots = read_input_snapshots(spark, config, run_id, manifest)
    jobs = read_live_features(spark, config, run_id, snapshots, "jobs")
    candidates = read_live_features(spark, config, run_id, snapshots, "candidates")
    try:
        for matcher in pending:
            run_matcher(
                spark,
                config,
                run_id,
                matcher,
                jobs,
                candidates,
                snapshots["lake.candidate_features"],
            )
    finally:
        jobs.unpersist()
        candidates.unpersist()


def main() -> None:
    parser = stage_argument_parser(__doc__)
    parser.add_argument("--matcher", choices=sorted(MATCHERS), help="Run one matcher only")
    args = parser.parse_args()
    config = load_config(args.config, lake_only=True)
    selected = [MATCHERS[args.matcher]] if args.matcher else list(MATCHERS.values())
    spark = create_spark(config, f"PrismaLake match {args.run_id}")
    try:
        run_matching(spark, config, args.run_id, selected)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
