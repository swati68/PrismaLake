"""Watermark window validation only; actual ingestion belongs to Member 1."""

from datetime import datetime, timedelta


def replay_window(
    watermark: datetime, upper: datetime, lookback_seconds: int
) -> tuple[datetime, datetime]:
    for value in (watermark, upper):
        if value.tzinfo is None or value.utcoffset().total_seconds() != 0:
            raise ValueError("Watermarks must be UTC-aware")
    if upper < watermark or lookback_seconds < 0:
        raise ValueError("Watermarks cannot move backwards")
    return watermark - timedelta(seconds=lookback_seconds), upper
