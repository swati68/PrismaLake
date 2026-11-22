import pytest

from common.run_logging import log_run


@pytest.mark.parametrize(
    ("stage", "matcher"),
    [("match", None), ("ingest", "lsh"), ("match", "invented"), ("publish", "exact")],
)
def test_log_run_rejects_matcher_inconsistent_with_stage(stage, matcher):
    with pytest.raises(ValueError, match="matcher"):
        with log_run(None, {}, "unit-run", stage, matcher=matcher):
            pytest.fail("The guard must reject the attempt before the stage body runs")
