import csv
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from common.contracts import validate_rows
from scripts.prepare_djinni import INPUTS, prepare

STAMP = datetime(2026, 11, 27, tzinfo=UTC).isoformat()


def parquet(path, entity, rows):
    pq.write_table(pa.Table.from_pylist(rows, schema=pa.schema(INPUTS[entity])), path)
    return path


def test_prepare_accounts_for_duplicates_conflicts_rejections_and_missing_values(tmp_path):
    candidate = {
        "id": "keep",
        "Position": "  ",
        "CV": 'line one\n"line two"',
        "Experience Years": 2.5,
    }
    candidates = parquet(
        tmp_path / "candidates.parquet",
        "candidates",
        [
            candidate,
            candidate,
            {**candidate, "id": "conflict"},
            {**candidate, "id": "conflict", "CV": "another profile"},
            {**candidate, "id": "missing", "CV": None},
            {**candidate, "id": "bad", "Experience Years": float("inf")},
            {**candidate, "id": "nul", "CV": "\x00"},
        ],
    )
    jobs = parquet(
        tmp_path / "jobs.parquet",
        "jobs",
        [
            {"id": "job-1", "Position": "Job", "Long Description": "", "Exp Years": "no_exp"},
            {"id": "job-2", "Position": "Job", "Long Description": "text", "Exp Years": "unknown"},
            {"id": "job-3", "Position": "", "Long Description": "text"},
        ],
    )
    output = tmp_path / "prepared"
    stats = prepare({"candidates": [candidates], "jobs": [jobs]}, output, STAMP, None, 2)["tables"]
    assert stats["app.candidates"]["final_rows"] == 1
    assert stats["app.candidates"]["duplicate_rows_dropped"] == 1
    assert stats["app.candidates"]["rejected_by_reason"] == {
        "conflicting_id": 2,
        "invalid_candidate_experience": 1,
        "missing_resume_text": 1,
        "nul_in_resume_text": 1,
    }
    assert stats["app.candidates"]["null_output"]["skills_text"] == 1
    assert stats["app.jobs"]["diagnostics"]["unmapped_job_experience_labels"] == 1
    assert stats["app.jobs"]["null_output"]["experience_required"] == 1
    assert stats["app.jobs"]["blank_output"]["description"] == 1
    assert stats["app.jobs"]["rejected_by_reason"] == {"missing_title": 1}
    with (output / "candidates.csv").open(newline="") as stream:
        [row] = list(csv.DictReader(stream))
    assert row["candidate_id"] == "keep"
    assert row["resume_text"] == candidate["CV"]
    validate_rows(
        "app.candidates",
        [
            {
                **row,
                "title": None,
                "category": None,
                "english_level": None,
                "skills_text": None,
                "experience_years": float(row["experience_years"]),
                "is_deleted": False,
            }
        ],
    )
    for table in stats.values():
        assert table["scanned_rows"] == (
            table["rejected_rows"] + table["duplicate_rows_dropped"] + table["final_rows"]
        )


def test_random_sample_spans_shards_and_is_seeded_and_batch_independent(tmp_path):
    paths = [
        parquet(
            tmp_path / f"{start}.parquet",
            "candidates",
            [{"id": str(row), "CV": str(row)} for row in range(start, start + 8)],
        )
        for start in (0, 8, 16)
    ]
    output = tmp_path / "sample"
    repeated = tmp_path / "sample-repeat"
    changed = tmp_path / "sample-other-seed"
    report = prepare({"candidates": paths}, output, STAMP, 8, 1, seed=8)
    assert report["sampling"] == {"method": "seeded_random_without_replacement", "seed": 8}
    stats = report["tables"]["app.candidates"]
    assert stats["scanned_rows"] == stats["final_rows"] == 8
    assert all(shard["scanned_rows"] for shard in stats["inputs"])
    with (output / "candidates.csv").open() as stream:
        ids = [int(row["candidate_id"]) for row in csv.DictReader(stream)]
    assert ids == sorted(set(ids))
    assert ids[-1] >= 16
    assert prepare({"candidates": paths}, repeated, STAMP, 8, 11, seed=8) == report
    assert (output / "candidates.csv").read_bytes() == (repeated / "candidates.csv").read_bytes()
    prepare({"candidates": paths}, changed, STAMP, 8, 1, seed=9)
    assert (output / "candidates.csv").read_bytes() != (changed / "candidates.csv").read_bytes()


def test_schema_drift_does_not_publish_partial_output(tmp_path):
    invalid = Path(tmp_path / "wrong.parquet")
    pq.write_table(pa.table({"id": ["x"]}), invalid)
    output = tmp_path / "invalid"
    with pytest.raises(ValueError, match="Position"):
        prepare({"candidates": [invalid]}, output, STAMP, 1, 1)
    assert not output.exists()
