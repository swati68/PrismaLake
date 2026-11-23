"""Generate small synthetic interface examples, not NLP or matcher results."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

from common.contracts import schema

ROOT = Path(__file__).resolve().parents[1]
STAMP = "2026-11-18T00:00:00Z"
RUN_ID = "fixture-v1"
SKILLS = ("python", "sql", "java", "spark", "testing")
CATEGORIES = ("data", "backend", "frontend", "qa", "platform")


def encode(rows):
    return "".join(json.dumps(row, separators=(",", ":"), allow_nan=False) + "\n" for row in rows)


def payload_digest(rows) -> str:
    canonical = json.dumps(
        sorted(rows, key=lambda r: (r["job_id"], r["rank"], r["candidate_id"])),
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )
    return hashlib.sha256(canonical.encode()).hexdigest()


def fixture_data() -> dict[str, list[dict]]:
    candidates = [
        {
            "candidate_id": f"candidate_{i:03d}",
            "title": None if i % 17 == 0 else f"Synthetic profile {i}",
            "resume_text": ""
            if i == 7
            else f"Synthetic profile {i}. Experience with {SKILLS[i % 5]}. Career context retained.",
            "skills_text": None if i % 7 == 0 else SKILLS[i % 5],
            "experience_years": None if i % 7 == 0 else float(i % 16),
            "category": None if i % 19 == 0 else CATEGORIES[i % 5],
            "english_level": None if i % 4 == 0 else ("intermediate" if i % 2 else "advanced"),
            "updated_at": STAMP,
            "is_deleted": i % 20 == 0,
        }
        for i in range(1, 201)
    ]
    jobs = [
        {
            "job_id": f"job_{i:03d}",
            "title": f"Synthetic role {i}",
            "description": ""
            if i == 13
            else f"Synthetic role using {SKILLS[i % 5]}. Description for fixture testing.",
            "required_skills_text": None if i % 13 == 0 else SKILLS[i % 5],
            "experience_required": None if i % 13 == 0 else float(i % 8),
            "category": None if i % 17 == 0 else CATEGORIES[i % 5],
            "updated_at": STAMP,
            "is_deleted": i % 10 == 0,
        }
        for i in range(1, 51)
    ]

    def features(records, key, text):
        return [
            {
                "id": row[key],
                "skills": [] if not row[text] else [SKILLS[i % 5]],
                "extraction_confidence": 0.0 if not row[text] else 0.8,
                "unmapped_text_ratio": 1.0 if not row[text] else (0.1, 0.4, 0.7)[i % 3],
                "text_length": len(row[text]),
                # Sparse one-hot examples are deliberate mocks, never MiniLM outputs.
                "embedding": [1.0 if position == i % 384 else 0.0 for position in range(384)],
                "model_version": "synthetic-onehot-fixture-v1",
                "run_id": RUN_ID,
            }
            for i, row in enumerate(records)
        ]

    active = [row for row in candidates if not row["is_deleted"]]
    matchers = schema("lake.matches")["properties"]["matcher"]["enum"]
    matches = []
    for index, job in enumerate(row for row in jobs if not row["is_deleted"]):
        for matcher_index, matcher in enumerate(matchers):
            for rank in range(1, 6):
                candidate = active[(index * len(matchers) + matcher_index + rank - 1) % len(active)]
                # Fixed illustrative values, no scoring formula or matching implementation.
                value = (0.95, 0.85, 0.75, 0.65, 0.55)[rank - 1]
                matches.append(
                    {
                        "run_id": RUN_ID,
                        "job_id": job["job_id"],
                        "candidate_id": candidate["candidate_id"],
                        "matcher": matcher,
                        "semantic_score": value,
                        "skill_score": 0.8,
                        "experience_score": None
                        if candidate["experience_years"] is None
                        or job["experience_required"] is None
                        else 0.7,
                        "final_score": value,
                        "score_low": round(value - 0.1, 2),
                        "score_high": min(1.0, round(value + 0.1, 2)),
                        "rank": rank,
                        "computed_at": STAMP,
                    }
                )
    serving = [row for row in matches if row["matcher"] == "lsh"]
    return {
        "app.candidates": candidates,
        "app.jobs": jobs,
        "lake.candidates": [{**row, "ingested_at": STAMP, "run_id": RUN_ID} for row in candidates],
        "lake.jobs": [{**row, "ingested_at": STAMP, "run_id": RUN_ID} for row in jobs],
        "lake.ingestion_state": [
            {"table_name": name, "watermark": STAMP} for name in ("app.candidates", "app.jobs")
        ],
        "lake.candidate_features": features(candidates, "candidate_id", "resume_text"),
        "lake.job_features": features(jobs, "job_id", "description"),
        "lake.matches": matches,
        "prismalake.matches": serving,
        "prismalake.published_runs": [
            {
                "run_id": RUN_ID,
                "published_at": STAMP,
                "input_snapshot_id": None,
                "row_count": len(serving),
                "content_sha256": payload_digest(serving),
            }
        ],
        "lake.run_manifest": [
            {
                "run_id": "fixture-example-not-a-measurement",
                "stage": "match",
                "matcher": "lsh",
                "started_at": STAMP,
                "finished_at": STAMP,
                "input_snapshot_id": None,
                "rows_in": 250,
                "rows_out": len(serving),
                "num_executors": 1,
                "status": "SUCCEEDED",
            }
        ],
    }


def generated_files() -> dict[str, str]:
    data = fixture_data()
    outputs = {table.replace(".", "_") + ".jsonl": encode(rows) for table, rows in data.items()}
    manifest = {
        "fixture_version": 1,
        "run_id": RUN_ID,
        "provenance": "Entirely synthetic; scores and embeddings are interface examples, not model or benchmark results.",
        "tables": {
            table: {
                "file": table.replace(".", "_") + ".jsonl",
                "rows": len(rows),
                "sha256": hashlib.sha256(
                    outputs[table.replace(".", "_") + ".jsonl"].encode()
                ).hexdigest(),
                "seed_by_default": table != "lake.run_manifest",
            }
            for table, rows in data.items()
        },
    }
    outputs["manifest.json"] = json.dumps(manifest, indent=2) + "\n"
    return outputs


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    folder = ROOT / "data/fixtures"
    folder.mkdir(parents=True, exist_ok=True)
    for name, content in generated_files().items():
        path = folder / name
        if args.check:
            if not path.is_file() or path.read_text() != content:
                raise SystemExit(f"Fixture is stale: {name}")
        else:
            path.write_text(content)


if __name__ == "__main__":
    main()
