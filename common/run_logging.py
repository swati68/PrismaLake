"""Append one terminal manifest event per attempt; never update old events."""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone

from common.contracts import spark_rows, spark_schema
from common.tables import append_rows


@dataclass
class RunMetrics:
    rows_in: int = 0
    rows_out: int = 0


@contextmanager
def log_run(spark, config: dict, run_id: str, stage: str, *, input_snapshot_id=None):
    started = datetime.now(timezone.utc)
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
            "started_at": started.isoformat(),
            "finished_at": datetime.now(timezone.utc).isoformat(),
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
