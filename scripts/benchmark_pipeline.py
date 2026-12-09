"""Run or collect B2/B3 measurements using the stage runner and Iceberg manifest."""

import argparse
import hashlib
import subprocess
from pathlib import Path

from pyspark.errors import AnalysisException
from pyspark.sql import functions

from common.config import load_config
from common.spark import EXECUTOR_MEASUREMENT, create_spark
from common.tables import read_table
from scripts.benchmark_results import write_result
from scripts.pipeline_status import STAGES
from scripts.run_pipeline import prepare_run, run_pipeline, validate_run_id


def manifest_records(spark, config, run_id):
    try:
        frame = read_table(spark, config, "lake.run_manifest").where(
            functions.col("run_id") == run_id
        )
    except AnalysisException as error:
        if error.getErrorClass() not in {"TABLE_OR_VIEW_NOT_FOUND", "SCHEMA_NOT_FOUND"}:
            raise
        return []
    # Format timestamps in Spark's UTC session before crossing the Python boundary.
    frame = frame.select(
        "*",
        functions.unix_micros("started_at").alias("started_at_utc_micros"),
        functions.unix_micros("finished_at").alias("finished_at_utc_micros"),
    ).drop("started_at", "finished_at")
    rows = []
    # Only this run's small manifest, never any source or feature tables.
    for row in frame.orderBy("started_at_utc_micros", "stage", "matcher").toLocalIterator():
        item = row.asDict()
        item["duration_ms"] = (
            item["finished_at_utc_micros"] - item["started_at_utc_micros"]
        ) / 1000
        rows.append(item)
    return rows


def executor_limitations(benchmark, config, successful, collect_only):
    requested = int(config["spark"]["num_executors"])
    reasons = []
    if benchmark == "B3" and (config["scale"]["factor"] != 10 or requested not in (2, 4, 8)):
        reasons.append("B3 requires 10x and a 2, 4 or 8 executor case")
    if not config["spark"]["fixed_executors"]:
        reasons.append("Fixed executor allocation is disabled")
    if any(row["num_executors"] != requested for row in successful):
        reasons.append("Observed worker count differs from requested")
    if collect_only:
        reasons.append("Existing manifest rows have no executor measurement version")
    return reasons


def assess(benchmark, config, data_kind, records, stages, stage_exit=None, *, collect_only=False):
    expected = STAGES[1:] if config["scale"].get("source_warehouse") else STAGES
    requested = int(config["spark"]["num_executors"])
    factor = config["scale"]["factor"]
    reasons = []
    successful = [row for row in records if row["status"] == "SUCCEEDED"]
    identities = {(row["stage"], row["matcher"]) for row in successful}
    required = {(stage, "lsh" if stage == "match" else None) for stage in expected}
    missing = sorted(stage for stage, _ in required - identities)
    if missing or set(stages) != set(expected):
        reasons.append("Incomplete stage coverage")
    if stage_exit is not None or len(successful) != len(records):
        reasons.append("One or more attempts failed")
    if len(identities) != len(successful):
        reasons.append("Multiple successful attempts for the same stage and matcher")
    if config["environment"] != "dataproc":
        reasons.append("Local or non-Dataproc measurement")
    supported_kinds = {"real", "real-sample"} if factor == 1 else {"synthetic"}
    if data_kind not in supported_kinds:
        reasons.append("Input kind does not match the benchmark scale")
    if benchmark == "B2" and factor == 1 and config["scale"].get("source_warehouse"):
        reasons.append("B2 at 1x requires the original PostgreSQL ingestion profile")
    reasons.extend(executor_limitations(benchmark, config, successful, collect_only))
    return {
        "comparison_eligible": not reasons,
        "limitations": reasons,
        "expected_stages": list(expected),
        "missing_stages": missing,
        "stage_exit_code": stage_exit,
        "requested_executors": requested,
        "executor_measurement": None if collect_only else EXECUTOR_MEASUREMENT,
        "fixed_executors": config["spark"]["fixed_executors"],
        "spark_settings": config["spark"].get("conf", {}),
        "scale_factor": factor,
        "configured_input_snapshots": config["inputs"]["snapshots"],
        "configured_model_name": config["features"]["model_name"],
        "measurements": records,
    }


def collect(config, run_id):
    collector = config
    if config["environment"] == "dataproc":
        collector = {
            **config,
            "spark": {
                **config["spark"],
                "master": "yarn",
                "num_executors": 1,
                "fixed_executors": True,
                "conf": {**config["spark"].get("conf", {}), "spark.submit.deployMode": "client"},
            },
        }
    spark = create_spark(collector, "PrismaLake benchmark manifest export")
    try:
        return manifest_records(spark, config, run_id)
    finally:
        spark.stop()


def fingerprint_inputs(parser, paths):
    input_artifacts = {}
    for path in paths:
        if not path.is_file():
            parser.error(f"Missing input artifact: {path}")
        with path.open("rb") as stream:
            input_artifacts[str(path)] = hashlib.file_digest(stream, "sha256").hexdigest()
    return input_artifacts


def measured_stages(parser, args, config):
    derived = config["scale"].get("source_warehouse")
    if args.iceberg_only:
        if not derived:
            parser.error("--iceberg-only requires a derived scale profile")
        return ("features", "match")
    if args.stage:
        return (args.stage,)
    return STAGES[1:] if derived else STAGES


def main():
    parser = argparse.ArgumentParser(description=__doc__, fromfile_prefix_chars="@")
    parser.add_argument("--benchmark", required=True, choices=("B2", "B3"))
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--dataset", required=True)
    parser.add_argument(
        "--data-kind", required=True, choices=("real", "real-sample", "synthetic", "fixture")
    )
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument(
        "--input-artifact",
        action="append",
        default=[],
        type=Path,
        help="Record a content hash for an input file, such as a preparation report",
    )
    selection = parser.add_mutually_exclusive_group()
    selection.add_argument("--stage", choices=STAGES, help="Measure only one stage; always partial")
    selection.add_argument("--collect-only", action="store_true", help="Export an existing run ID")
    selection.add_argument(
        "--iceberg-only",
        action="store_true",
        help="Run features and LSH on a derived scale without publication",
    )
    args = parser.parse_args()
    if args.output.exists():
        parser.error("Result file already exists")
    validate_run_id(args.run_id)
    input_artifacts = fingerprint_inputs(parser, args.input_artifact)
    config = load_config(args.config, lake_only=True)
    stages = measured_stages(parser, args, config)
    stage_exit = None
    blocker = None
    if not args.collect_only:
        try:
            plan = prepare_run(args.config, args.run_id, stage=args.stage)
        except ValueError as error:
            blocker = str(error)
        else:
            plan["stages"] = stages
            # Include the effective source/serving connection settings in the
            # redacted config fingerprint for stages that use PostgreSQL.
            if {"ingest", "publish"}.intersection(plan["stages"]):
                config = load_config(args.config)
            try:
                run_pipeline(plan)
            except subprocess.CalledProcessError as error:
                stage_exit = error.returncode
    rows = [] if blocker else collect(config, args.run_id)
    details = assess(
        args.benchmark,
        config,
        args.data_kind,
        rows,
        stages,
        stage_exit,
        collect_only=args.collect_only,
    )
    if blocker:
        details["limitations"].append(blocker)
    if not rows and not blocker:
        details["limitations"].append("No terminal manifest records for this run ID")
    status = "measured" if details["comparison_eligible"] else "partial" if rows else "blocked"
    write_result(
        args.output,
        args.benchmark,
        status,
        config,
        args.dataset,
        args.data_kind,
        run_id=args.run_id,
        input_artifacts_sha256=input_artifacts,
        **details,
    )
    return int(status == "blocked" or stage_exit is not None)


if __name__ == "__main__":
    raise SystemExit(main())
