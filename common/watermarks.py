"""Validate UTC watermark replay windows."""

from datetime import datetime, timedelta

from common.contracts import utc


def replay_window(
    watermark: datetime, upper: datetime, lookback_seconds: int
) -> tuple[datetime, datetime]:
    watermark, upper = utc(watermark.isoformat()), utc(upper.isoformat())
    if lookback_seconds < 0:
        raise ValueError("Watermark lookback must be nonnegative")
    if upper < watermark:
        raise ValueError("Watermarks cannot move backwards")
    return watermark - timedelta(seconds=lookback_seconds), upper
