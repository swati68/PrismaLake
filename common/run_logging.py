"""Append one terminal manifest event per attempt; never update old events."""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime

from common.contracts import schema, spark_rows, spark_schema
from common.tables import append_rows


@dataclass
class RunMetrics:
    rows_in: int = 0
    rows_out: int = 0


def validate_matcher(stage: str, matcher: str | None) -> None:
    """Match events name their matcher; every other stage leaves it null."""
    matchers = schema("lake.matches")["properties"]["matcher"]["enum"]
    if stage == "match" and matcher not in matchers:
        raise ValueError(f"Match events require a matcher from {matchers}, got {matcher!r}")
    if stage != "match" and matcher is not None:
        raise ValueError(f"Only match events carry a matcher, got {matcher!r} for {stage!r}")


@contextmanager
def log_run(spark, config: dict, run_id: str, stage: str, *, input_snapshot_id=None, matcher=None):
    validate_matcher(stage, matcher)
    started = datetime.now(UTC)
    metrics = RunMetrics()
    failure = None
    try:
        yield metrics
    except BaseException as error:
        failure = error
        raise
    finally:
        row = {
            "run_id": run_id,
            "stage": stage,
            "matcher": matcher,
            "started_at": started.isoformat(),
            "finished_at": datetime.now(UTC).isoformat(),
            "input_snapshot_id": input_snapshot_id,
            "rows_in": metrics.rows_in,
            "rows_out": metrics.rows_out,
            "num_executors": int(config["spark"]["num_executors"]),
            "status": "FAILED" if failure else "SUCCEEDED",
        }
        try:
            frame = spark.createDataFrame(
                spark_rows("lake.run_manifest", [row]), spark_schema("lake.run_manifest")
            )
            append_rows(frame, config, "lake.run_manifest")
        except Exception as logging_error:
            if failure is None:
                raise
            failure.add_note(f"Manifest append also failed: {type(logging_error).__name__}")
