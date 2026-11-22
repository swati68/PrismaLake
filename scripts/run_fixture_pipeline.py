"""Future real-stage CI runner. Requires a clean local lake, not seeded outputs."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import subprocess

from common.config import ROOT, load_config
from common.contracts import validate_rows
from common.spark import create_spark
from common.tables import initialize_lake, read_table
from scripts.load_fixtures import seed_postgres
from scripts.pipeline_status import STAGES, missing_stages
from scripts.validate_fixtures import validate_fixtures


def json_row(row):
    return {
        key: value.replace(tzinfo=timezone.utc).isoformat()
        if isinstance(value, datetime)
        else value
        for key, value in row.asDict(recursive=True).items()
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default="conf/local.yaml")
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args()
    _safe_run_id(args.run_id)
    missing = missing_stages()
    if missing:
        raise SystemExit("Cannot run fixture pipeline; missing real stages: " + ", ".join(missing))
    config = load_config(args.config)
    if config["environment"] != "local":
        raise SystemExit("This fixture runner is local-only")
    fixtures = validate_fixtures()
    # Seed SOURCE ONLY. Computed and serving examples cannot satisfy this test.
    seed_postgres(config, {k: v for k, v in fixtures.items() if k.startswith("app.")})
    spark = create_spark(config, "PrismaLake clean-lake check")
    try:
        initialize_lake(spark, config)
        for name in (
            "lake.candidates",
            "lake.jobs",
            "lake.ingestion_state",
            "lake.candidate_features",
            "lake.job_features",
            "lake.matches",
        ):
            if read_table(spark, config, name).limit(1).count():
                raise SystemExit(
                    "Pipeline verification requires a clean lake; use an isolated Compose project"
                )
    finally:
        spark.stop()
    for stage in STAGES:
        subprocess.run(
            [
                "spark-submit",
                str(ROOT / "stages" / stage / "run.py"),
                "--config",
                args.config,
                "--run-id",
                args.run_id,
            ],
            check=True,
        )
    spark = create_spark(config, "PrismaLake real fixture pipeline verification")
    try:
        for name in (
            "lake.candidates",
            "lake.jobs",
            "lake.candidate_features",
            "lake.job_features",
            "lake.matches",
        ):
            frame = read_table(spark, config, name).where(f"run_id = '{_safe_run_id(args.run_id)}'")
            rows = [json_row(row) for row in frame.collect()]
            if not rows:
                raise AssertionError(f"Real stage produced no fixture output: {name}")
            validate_rows(name, rows)
        manifest = (
            read_table(spark, config, "lake.run_manifest")
            .where(f"run_id = '{_safe_run_id(args.run_id)}'")
            .collect()
        )
        assert set(STAGES) <= {row.stage for row in manifest if row.status == "SUCCEEDED"}
        matches = read_table(spark, config, "lake.matches").where(
            f"run_id = '{_safe_run_id(args.run_id)}'"
        )
        for entity, key in [("candidates", "candidate_id"), ("jobs", "job_id")]:
            deleted = read_table(spark, config, "lake." + entity).where("is_deleted").select(key)
            assert matches.join(deleted, key).count() == 0, "Deleted entity appeared in real output"
        served = read_table(spark, config, "prismalake.latest_matches")
        expected = matches.where("matcher = 'lsh'")
        validate_rows("prismalake.matches", [json_row(row) for row in served.collect()])
        assert expected.select(served.columns).exceptAll(served).count() == 0
        assert served.exceptAll(expected.select(served.columns)).count() == 0
    finally:
        spark.stop()
    print("PASS: real ingest → features → match → publish fixture pipeline and contracts")


def _safe_run_id(value):
    if not value or len(value) > 128 or not all(char.isalnum() or char in "-_" for char in value):
        raise ValueError("Fixture run ID must contain only letters, digits, hyphen or underscore")
    return value


if __name__ == "__main__":
    main()
