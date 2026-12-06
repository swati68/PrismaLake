"""Validate all fixture rows, relationships, hashes, and ranking invariants."""

from __future__ import annotations

import hashlib
import json
from collections import defaultdict

from common.config import ROOT
from common.contracts import read_jsonl, validate_rows
from scripts.generate_fixtures import payload_digest


def validate_fixtures() -> dict[str, list[dict]]:  # noqa: C901 - allow list in tests/unit/test_complexity_allow_list.py
    folder = ROOT / "data/fixtures"
    manifest = json.loads((folder / "manifest.json").read_text())
    data = {}
    for table, entry in manifest["tables"].items():
        path = folder / entry["file"]
        if hashlib.sha256(path.read_bytes()).hexdigest() != entry["sha256"]:
            raise ValueError(f"Fixture checksum mismatch: {table}")
        data[table] = read_jsonl(path)
        if len(data[table]) != entry["rows"]:
            raise ValueError(f"Fixture count mismatch: {table}")
        validate_rows(table, data[table])
    for entity, source_key in [("candidates", "candidate_id"), ("jobs", "job_id")]:
        raw = data["lake." + entity]
        if [
            {k: v for k, v in row.items() if k not in {"ingested_at", "run_id"}} for row in raw
        ] != data["app." + entity]:
            raise ValueError("Raw fixture does not preserve source fields")
        feature_table = "lake.candidate_features" if entity == "candidates" else "lake.job_features"
        if {r["id"] for r in data[feature_table]} != {r[source_key] for r in raw}:
            raise ValueError("Feature identifiers do not match source identifiers")
    candidates = {r["candidate_id"]: r for r in data["lake.candidates"]}
    jobs = {r["job_id"]: r for r in data["lake.jobs"]}
    groups = defaultdict(list)
    for row in data["lake.matches"]:
        if candidates[row["candidate_id"]]["is_deleted"] or jobs[row["job_id"]]["is_deleted"]:
            raise ValueError("Deleted entity appears in matches")
        groups[row["job_id"], row["matcher"], row["run_id"]].append(row)
    for rows in groups.values():
        ordered = sorted(rows, key=lambda row: row["rank"])
        if [row["rank"] for row in ordered] != list(range(1, len(rows) + 1)):
            raise ValueError("Ranks must be contiguous from 1")
        if [row["final_score"] for row in ordered] != sorted(
            (row["final_score"] for row in ordered), reverse=True
        ):
            raise ValueError("Scores must descend with rank")
    expected = [r for r in data["lake.matches"] if r["matcher"] == "lsh"]
    if data["prismalake.matches"] != expected:
        raise ValueError("Serving fixture must equal LSH examples")
    publication = data["prismalake.published_runs"][0]
    if publication["row_count"] != len(expected) or publication["content_sha256"] != payload_digest(
        expected
    ):
        raise ValueError("Publication fixture digest/count mismatch")
    return data


if __name__ == "__main__":
    data = validate_fixtures()
    print(
        f"Validated {len(data)} table contracts and {sum(map(len, data.values()))} synthetic rows."
    )
