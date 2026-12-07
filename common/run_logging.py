"""Append one terminal manifest event per attempt; never update old events."""

from __future__ import annotations

import json
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from logging import getLogger

from common.contracts import spark_rows, spark_schema, validate_row
from common.spark import EXECUTOR_MEASUREMENT, observed_executors
from common.tables import append_rows

LOGGER = getLogger(__name__)


@dataclass
class RunMetrics:
    rows_in: int = 0
    rows_out: int = 0


@contextmanager
def log_run(
    spark,
    config: dict,
    run_id: str,
    stage: str,
    *,
    input_snapshot_id: int | None = None,
    matcher: str | None = None,
):
    started = datetime.now(UTC)
    row = {
        "run_id": run_id,
        "stage": stage,
        "matcher": matcher,
        "started_at": started.isoformat(),
        "finished_at": started.isoformat(),
        "input_snapshot_id": input_snapshot_id,
        "rows_in": 0,
        "rows_out": 0,
        # This placeholder validates the call and is never submitted to Iceberg.
        "num_executors": 1,
        "status": "SUCCEEDED",
    }
    metrics = RunMetrics()
    # Fail before the stage body runs: an invalid call is a caller error, not an attempt.
    validate_row("lake.run_manifest", row)
    failure = None
    try:
        yield metrics
    except BaseException as error:
        failure = error
        raise
    finally:
        finished = datetime.now(UTC)
        row.update(
            finished_at=finished.isoformat(),
            rows_in=metrics.rows_in,
            rows_out=metrics.rows_out,
            num_executors=None,
            status="FAILED" if failure is not None else "SUCCEEDED",
        )
        try:
            observed = observed_executors(spark, started, finished)
            row["num_executors"] = observed
            if observed == 0:
                raise RuntimeError("The frozen manifest cannot record zero observed workers")
            requested = int(config["spark"]["num_executors"])
            if observed != requested:
                LOGGER.warning(
                    "%s requested %s executors; observed a peak of %s during the attempt",
                    stage,
                    requested,
                    observed,
                )
            frame = spark.createDataFrame(
                spark_rows("lake.run_manifest", [row]), spark_schema("lake.run_manifest")
            )
            append_rows(frame, config, "lake.run_manifest")
        except Exception as logging_error:
            LOGGER.error(
                "PrismaLake terminal attempt without confirmed Iceberg manifest: %s",
                json.dumps(
                    {
                        **row,
                        "manifest_write_confirmed": False,
                        "executor_measurement": EXECUTOR_MEASUREMENT,
                        "error_type": type(logging_error).__name__,
                    }
                ),
            )
            if failure is None:
                raise
            failure.add_note(f"Manifest append also failed: {type(logging_error).__name__}")
