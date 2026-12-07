from datetime import UTC, datetime, timedelta

import pytest

from common.watermarks import replay_window


def test_inclusive_replay_lookback_preserves_equal_timestamp_boundary():
    mark = datetime(2026, 11, 18, tzinfo=UTC)
    lower, upper = replay_window(mark, mark + timedelta(minutes=1), 300)
    assert lower == mark - timedelta(minutes=5)
    assert lower <= mark <= upper


def test_watermark_never_moves_backwards():
    mark = datetime(2026, 11, 18, tzinfo=UTC)
    with pytest.raises(ValueError):
        replay_window(mark, mark - timedelta(seconds=1), 300)
    with pytest.raises(ValueError):
        replay_window(mark.replace(tzinfo=None), mark, 300)
    with pytest.raises(ValueError, match="lookback must be nonnegative"):
        replay_window(mark, mark, -1)
