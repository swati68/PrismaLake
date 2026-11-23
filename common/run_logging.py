"""Append one terminal manifest event per attempt; never update old events."""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime

from common.contracts import spark_rows, spark_schema, validate_row
from common.tables import append_rows


@dataclass
class RunMetrics:
    rows_in: int = 0
    rows_out: int = 0


def build_terminal_event(attempt: dict, metrics: RunMetrics, status: str) -> dict:
    return {
        **attempt,
        "finished_at": datetime.now(UTC).isoformat(),
        "rows_in": metrics.rows_in,
        "rows_out": metrics.rows_out,
        "status": status,
    }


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
    attempt = {
        "run_id": run_id,
        "stage": stage,
        "matcher": matcher,
        "started_at": datetime.now(UTC).isoformat(),
        "input_snapshot_id": input_snapshot_id,
        "num_executors": int(config["spark"]["num_executors"]),
    }
    metrics = RunMetrics()
    # Fail before the stage body runs: an invalid call is a caller error, not an attempt.
    validate_row("lake.run_manifest", build_terminal_event(attempt, metrics, "SUCCEEDED"))
    failure = None
    try:
        yield metrics
    except BaseException as error:
        failure = error
        raise
    finally:
        row = build_terminal_event(attempt, metrics, "FAILED" if failure else "SUCCEEDED")
        try:
            frame = spark.createDataFrame(
                spark_rows("lake.run_manifest", [row]), spark_schema("lake.run_manifest")
            )
            append_rows(frame, config, "lake.run_manifest")
        except Exception as logging_error:
            if failure is None:
                raise
            failure.add_note(f"Manifest append also failed: {type(logging_error).__name__}")
