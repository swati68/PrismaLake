"""Publish a run's LSH matches to PostgreSQL by Write–Audit–Publish (ADR 1, run lifecycle §6).

spark-submit stages/publish/run.py --config conf/<env>.yaml --run-id <id>
"""

from __future__ import annotations

import argparse
import json
from dataclasses import dataclass

from common.config import load_config
from common.digest import compute_payload_digest
from common.run_logging import log_run
from common.spark import create_spark
from common.tables import current_snapshot_id, read_table
from stages.publish.core import (
    AuditFailedError,
    ConflictingDigestError,
    PublicationDecision,
    audit_matches,
    decide_publication,
    select_lsh_rows,
)
from stages.publish.serving import (
    prepare_staging,
    publish_staged_rows,
    read_published_digest,
    stage_rows,
)


@dataclass(frozen=True)
class PublicationOutcome:
    run_id: str
    decision: PublicationDecision
    input_snapshot_id: int | None
    rows_in: int
    rows_out: int
    digest: str


def publish_run(spark, config: dict, run_id: str) -> PublicationOutcome:
    """Run §6 steps 1–7 for one run; raise on audit failure or conflicting content."""
    snapshot_id = current_snapshot_id(spark, config, "lake.matches")
    with log_run(spark, config, run_id, "publish", input_snapshot_id=snapshot_id) as metrics:
        matches = select_lsh_rows(
            read_table(spark, config, "lake.matches", snapshot_id=snapshot_id), run_id
        )
        report = audit_matches(
            matches,
            read_table(spark, config, "lake.candidates"),
            read_table(spark, config, "lake.jobs"),
        )
        metrics.rows_in = report.row_count
        if report.failed_rules:
            raise AuditFailedError(run_id, report)
        digest = compute_payload_digest(matches)
        decision = decide_publication(read_published_digest(config, run_id), digest)
        if decision is PublicationDecision.PUBLISH:
            prepare_staging(config, run_id)
            stage_rows(matches, config)
            decision, metrics.rows_out = publish_staged_rows(
                config,
                run_id,
                input_snapshot_id=snapshot_id,
                row_count=report.row_count,
                digest=digest,
            )
        if decision is PublicationDecision.CONFLICTING_DIGEST:
            raise ConflictingDigestError(run_id)
    return PublicationOutcome(
        run_id, decision, snapshot_id, metrics.rows_in, metrics.rows_out, digest
    )


def parse_arguments(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--config", required=True, help="Environment config, e.g. conf/local.yaml")
    parser.add_argument("--run-id", required=True, type=_non_empty, help="Run to publish")
    return parser.parse_args(argv)


def main(argv=None) -> None:
    arguments = parse_arguments(argv)
    config = load_config(arguments.config)
    spark = create_spark(config, f"PrismaLake publish {arguments.run_id}")
    try:
        outcome = publish_run(spark, config, arguments.run_id)
    finally:
        spark.stop()
    print(
        json.dumps(
            {
                "run_id": outcome.run_id,
                "decision": outcome.decision.value,
                "input_snapshot_id": outcome.input_snapshot_id,
                "rows_in": outcome.rows_in,
                "rows_out": outcome.rows_out,
                "content_sha256": outcome.digest,
            }
        )
    )


def _non_empty(value: str) -> str:
    if not value.strip():
        raise argparse.ArgumentTypeError("run_id must not be empty")
    return value


if __name__ == "__main__":
    main()
