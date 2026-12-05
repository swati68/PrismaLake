"""Small builders for match tests (not a test module)."""

from datetime import UTC, datetime

import numpy as np

JOB_SCHEMA = (
    "job_id string, skills array<string>, extraction_confidence double, "
    "embedding array<double>, experience_required double"
)
CANDIDATE_SCHEMA = (
    "candidate_id string, skills array<string>, extraction_confidence double, "
    "embedding array<double>, experience_years double"
)


def unit(*values):
    vector = np.zeros(384)
    vector[: len(values)] = values
    return (vector / np.linalg.norm(vector)).tolist()


def as_json(row):
    return {
        key: value.astimezone(UTC).isoformat() if isinstance(value, datetime) else value
        for key, value in row.asDict(recursive=True).items()
    }
