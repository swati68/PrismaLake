"""Verify the real stage CLIs on a local lake seeded with PostgreSQL sources only."""

from __future__ import annotations

import argparse
import json

from pyspark.sql import functions

from common.config import load_config
from common.contracts import validate_rows
from common.spark import create_spark
from common.tables import initialize_lake, read_table
from scripts.load_fixtures import seed_postgres
from scripts.pipeline_status import STAGES
from scripts.run_pipeline import prepare_run, run_pipeline, run_stage
from scripts.validate_fixtures import validate_fixtures

OUTPUT_TABLES = (
    "lake.candidates",
    "lake.jobs",
    "lake.candidate_features",
    "lake.job_features",
    "lake.matches",
)


class PipelineVerificationError(RuntimeError):
    """The fixture pipeline did not produce its required outputs."""


def require(condition, message):
    if not condition:
        raise PipelineVerificationError(message)


def collect_contract_rows(frame):
    """Serialize fixture-sized outputs on Spark's side with an explicit UTC timezone."""
    encoded = functions.to_json(
        functions.struct(*(functions.col(name) for name in frame.columns)),
        {
            "timeZone": "UTC",
            "timestampFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX",
            "ignoreNullFields": "false",
        },
    )
    return [json.loads(row[0]) for row in frame.select(encoded).collect()]


def verify_no_deleted_matches(spark, config, matches):
    for entity, key in [("candidates", "candidate_id"), ("jobs", "job_id")]:
        deleted = read_table(spark, config, "lake." + entity).where("is_deleted").select(key)
        require(
            not matches.join(deleted, key).limit(1).count(),
            f"lake.matches contains a deleted entity from lake.{entity}",
        )


def verify_outputs(spark, config, run_id):
    tables = {
        name: read_table(spark, config, name).where(functions.col("run_id") == run_id)
        for name in OUTPUT_TABLES
    }
    for name, frame in tables.items():
        rows = collect_contract_rows(frame)
        require(rows, f"Real stage produced no fixture output: {name}")
        validate_rows(name, rows)
    succeeded = {
        (row.stage, row.matcher)
        for row in read_table(spark, config, "lake.run_manifest")
        .where((functions.col("run_id") == run_id) & (functions.col("status") == "SUCCEEDED"))
        .select("stage", "matcher")
        .distinct()
        .collect()
    }
    expected_events = {(stage, None) for stage in STAGES if stage != "match"} | {
        ("match", matcher) for matcher in ("lsh", "keyword", "exact")
    }
    missing = sorted(expected_events - succeeded)
    require(not missing, f"lake.run_manifest lacks successful stages: {', '.join(missing)}")
    matches = tables["lake.matches"]
    verify_no_deleted_matches(spark, config, matches)
    served = read_table(spark, config, "prismalake.latest_matches")
    expected = matches.where("matcher = 'lsh'").select(served.columns)
    validate_rows("prismalake.matches", collect_contract_rows(served))
    require(
        not expected.exceptAll(served).limit(1).count(),
        "prismalake.latest_matches is missing expected LSH rows",
    )
    require(
        not served.exceptAll(expected).limit(1).count(),
        "prismalake.latest_matches contains unexpected rows",
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default="conf/local.yaml")
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args()
    plan = prepare_run(args.config, args.run_id)
    config = load_config(args.config)
    if config["environment"] != "local" or config["scale"].get("source_warehouse"):
        raise SystemExit("Fixture verification requires a local PostgreSQL ingestion profile")
    fixtures = validate_fixtures()
    spark = create_spark(config, "PrismaLake clean-lake check")
    try:
        initialize_lake(spark, config)
        for name in (*OUTPUT_TABLES, "lake.ingestion_state"):
            require(
                not read_table(spark, config, name).limit(1).count(),
                f"{name} must be empty; use an isolated Compose project",
            )
    finally:
        spark.stop()
    seed_postgres(config, {key: value for key, value in fixtures.items() if key.startswith("app.")})
    run_pipeline(plan)
    for matcher in ("keyword", "exact"):
        run_stage(plan, "match", matcher=matcher)
    spark = create_spark(config, "PrismaLake real fixture pipeline verification")
    try:
        verify_outputs(spark, config, plan["run_id"])
    finally:
        spark.stop()
    print("PASS: real ingest → features → match → publish fixture pipeline and contracts")


if __name__ == "__main__":
    main()
