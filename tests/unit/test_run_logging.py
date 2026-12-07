import json
from datetime import UTC, datetime, timedelta
from unittest.mock import Mock

import pytest
from jsonschema import ValidationError

from common.run_logging import log_run

CONFIG = {"spark": {"num_executors": 1}}


@pytest.mark.parametrize(
    ("stage", "matcher"),
    [("match", None), ("ingest", "lsh"), ("match", "invented"), ("publish", "exact")],
)
def test_log_run_rejects_matcher_inconsistent_with_stage(stage, matcher):
    with pytest.raises(ValidationError):
        with log_run(None, CONFIG, "unit-run", stage, matcher=matcher):
            pytest.fail("An invalid manifest event must be rejected before the stage body runs")


def test_manifest_exports_observed_count_after_attempt(monkeypatch):
    from common import run_logging

    calls = []
    spark = Mock()

    def measure(_, started, finished):
        assert started <= finished
        calls.append("observed")
        return 3

    monkeypatch.setattr(run_logging, "observed_executors", measure)
    monkeypatch.setattr(run_logging, "spark_rows", lambda _, rows: rows)
    monkeypatch.setattr(run_logging, "spark_schema", lambda _: None)
    monkeypatch.setattr(run_logging, "append_rows", lambda *_: None)

    with log_run(spark, {"spark": {"num_executors": 8}}, "observed-run", "ingest"):
        assert not calls
    [event] = spark.createDataFrame.call_args.args[0]
    assert calls == ["observed"]
    assert event["num_executors"] == 3


def test_peak_counts_only_overlapping_non_driver_registrations():
    from common.spark import observed_executors

    spark = Mock()
    context = spark.sparkContext
    started = datetime(2026, 1, 1, tzinfo=UTC)
    finished = started + timedelta(seconds=10)
    start_ms = int(started.timestamp() * 1000)
    context.master = "local[2]"
    assert observed_executors(spark, started, finished) == 1

    context.master = "yarn"
    jvm = context._jsc.sc.return_value
    workers = jvm.statusStore().executorList.return_value.iterator.return_value

    def worker(name, added, removed=None):
        return Mock(
            id=Mock(return_value=name),
            addTime=Mock(return_value=Mock(getTime=Mock(return_value=start_ms + added))),
            removeTime=Mock(
                return_value=Mock(
                    isDefined=Mock(return_value=removed is not None),
                    get=Mock(
                        return_value=Mock(getTime=Mock(return_value=start_ms + (removed or 0)))
                    ),
                )
            ),
        )

    records = [
        worker("driver", -1),
        worker("before", -100, -1),
        worker("first", -1, 4000),
        worker("second", 1000, 4000),
        worker("third", 4000, 5000),
        worker("after", 10001),
    ]
    workers.hasNext.side_effect = [True] * len(records) + [False]
    workers.next.side_effect = records
    assert observed_executors(spark, started, finished) == 2
    jvm.statusStore().executorList.assert_called_once_with(False)


@pytest.mark.parametrize("telemetry_missing", [False, True])
def test_missing_executor_observation_logs_terminal_event_and_preserves_failure(
    monkeypatch, caplog, telemetry_missing
):
    from common import run_logging

    counter = (
        Mock(side_effect=OSError("status unavailable"))
        if telemetry_missing
        else Mock(return_value=0)
    )
    monkeypatch.setattr(run_logging, "observed_executors", counter)
    spark = Mock()
    failure = ValueError("stage error")
    with pytest.raises(ValueError) as captured:
        with log_run(spark, CONFIG, "run-zero", "ingest") as metrics:
            metrics.rows_in = 4
            raise failure
    assert captured.value is failure
    spark.createDataFrame.assert_not_called()
    [record] = caplog.records
    event = json.loads(record.args[0])
    assert (event["run_id"], event["status"], event["rows_in"], event["num_executors"]) == (
        "run-zero",
        "FAILED",
        4,
        None if telemetry_missing else 0,
    )


def test_append_failure_is_explicit_and_emits_successful_work_metrics(monkeypatch, caplog):
    from common import run_logging

    monkeypatch.setattr(run_logging, "observed_executors", Mock(return_value=1))
    monkeypatch.setattr(run_logging, "spark_rows", Mock())
    monkeypatch.setattr(run_logging, "spark_schema", Mock())
    monkeypatch.setattr(run_logging, "append_rows", Mock(side_effect=OSError("append unavailable")))
    with pytest.raises(OSError, match="append unavailable"):
        with log_run(Mock(), CONFIG, "run-append", "ingest") as metrics:
            metrics.rows_out = 2
    [record] = caplog.records
    event = json.loads(record.args[0])
    assert event["manifest_write_confirmed"] is False
    assert (event["status"], event["rows_out"], event["num_executors"]) == ("SUCCEEDED", 2, 1)
