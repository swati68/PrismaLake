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
