"""Measure B4 from an immutable match snapshot and the recorded stage attempts."""

import argparse
import hashlib
from pathlib import Path

from pyspark.sql import functions as sf

from common.cli import validate_run_id
from common.config import load_config
from common.evaluation import sample_jobs
from common.run_inputs import pinned_snapshot
from common.spark import create_spark
from common.tables import read_table
from scripts.benchmark_pipeline import manifest_records
from scripts.benchmark_results import write_result


def pair_recall(matches, cohort, top_k, candidates):
    columns = ["job_id", "candidate_id"]
    exact = matches.where(sf.col("matcher") == "exact").select(*columns)
    lsh = matches.where(sf.col("matcher") == "lsh").select(*columns)
    exact_per_job = min(top_k, candidates)
    jobs = [row.job_id for row in cohort.orderBy("job_id").collect()]
    counts = {row.job_id: row["count"] for row in exact.groupBy("job_id").count().collect()}
    if not jobs or not exact_per_job or counts != dict.fromkeys(jobs, exact_per_job):
        raise ValueError("Exact results do not cover the complete configured job cohort")
    denominator = len(jobs) * exact_per_job
    if exact.distinct().count() != denominator:
        raise ValueError("Duplicate exact pairs invalidate recall")
    hits = exact.join(lsh, columns, "left_semi").count()
    return {
        "cohort_jobs": len(jobs),
        "cohort_sha256": hashlib.sha256("\n".join(jobs).encode()).hexdigest(),
        "candidate_count": candidates,
        "exact_top_k_rows": denominator,
        "hits": hits,
        "recall_at_50": hits / denominator,
    }


def measure(spark, config, run_id, snapshot):
    pins = {
        table: pinned_snapshot(spark, config, table, run_id)
        for table in (
            "lake.candidates",
            "lake.jobs",
            "lake.candidate_features",
            "lake.job_features",
        )
    }
    if not all(pins.values()) or config["matching"]["top_k"] != 50:
        raise ValueError("B4 requires pinned inputs and top_k=50")
    jobs = read_table(spark, config, "lake.jobs", snapshot_id=pins["lake.jobs"])
    cohort = sample_jobs(
        jobs.where(~sf.col("is_deleted")), config["matching"]["baseline_job_sample"]
    )
    candidates = read_table(spark, config, "lake.candidates", snapshot_id=pins["lake.candidates"])
    matches = read_table(spark, config, "lake.matches", snapshot_id=snapshot).where(
        sf.col("run_id") == run_id
    )
    metrics = pair_recall(matches, cohort, 50, candidates.where(~sf.col("is_deleted")).count())
    attempts = [
        row
        for row in manifest_records(spark, config, run_id)
        if row["stage"] == "match" and row["matcher"] in {"lsh", "exact"}
    ]
    if (
        len(attempts) != 2
        or {row["matcher"] for row in attempts} != {"lsh", "exact"}
        or any(
            row["status"] != "SUCCEEDED"
            or row["input_snapshot_id"] != pins["lake.candidate_features"]
            for row in attempts
        )
    ):
        raise ValueError("B4 timings require one successful, pinned LSH and exact attempt each")
    counts = {row.matcher: row["count"] for row in matches.groupBy("matcher").count().collect()}
    if any(counts.get(row["matcher"]) != row["rows_out"] for row in attempts):
        raise ValueError("Match snapshot counts differ from the timed attempts")
    return {
        **metrics,
        "input_snapshots": pins,
        "match_snapshot": snapshot,
        "measurements": attempts,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--run-id", required=True, type=validate_run_id)
    parser.add_argument("--match-snapshot", required=True, type=int)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    config = load_config(args.config, lake_only=True)
    if config["environment"] == "dataproc":
        config["spark"]["master"] = "yarn"
        config["spark"]["conf"]["spark.submit.deployMode"] = "client"
    spark = create_spark(config, "PrismaLake B4 snapshot comparison")
    try:
        result = measure(spark, config, args.run_id, args.match_snapshot)
    finally:
        spark.stop()
    write_result(
        args.output,
        "B4",
        "measured",
        config,
        "Djinni seed-42 200/200",
        "real-sample",
        run_id=args.run_id,
        **result,
    )


if __name__ == "__main__":
    main()
