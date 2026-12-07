"""Stream the English Djinni Parquet releases into frozen PostgreSQL source CSVs."""

import argparse
import hashlib
import json
import math
import random
import sqlite3
from bisect import bisect_left
from collections import Counter
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from common.contracts import schema, utc

INPUTS = {
    "candidates": {
        "id": pa.string(),
        "Position": pa.string(),
        "CV": pa.string(),
        "Experience Years": pa.float64(),
        "Primary Keyword": pa.string(),
        "English Level": pa.string(),
    },
    "jobs": {
        "id": pa.string(),
        "Position": pa.string(),
        "Long Description": pa.string(),
        "Exp Years": pa.string(),
        "Primary Keyword": pa.string(),
    },
}
EXPERIENCE = {"no_exp": 0.0, "1y": 1.0, "2y": 2.0, "3y": 3.0, "5y": 5.0}
DEFAULT_SAMPLE_SEED = 42


class RejectedRecordError(ValueError):
    """A source row cannot satisfy the frozen PostgreSQL contract."""


def missing(value):
    return value is None or (isinstance(value, str) and not value.strip())


def text(value, field, *, required=False, nonblank=False):
    if isinstance(value, str) and "\x00" in value:
        raise RejectedRecordError(f"nul_in_{field}")
    if (required and value is None) or (nonblank and missing(value)):
        raise RejectedRecordError(f"missing_{field}")
    return value if required or not missing(value) else None


def map_row(entity, row, updated_at, diagnostics):
    source_id = text(row["id"], "id", required=True, nonblank=True)
    category = text(row["Primary Keyword"], "category")
    if entity == "candidates":
        experience = row["Experience Years"]
        if experience is not None and (not math.isfinite(experience) or experience < 0):
            raise RejectedRecordError("invalid_candidate_experience")
        result = {
            "candidate_id": source_id,
            "title": text(row["Position"], "title"),
            "resume_text": text(row["CV"], "resume_text", required=True),
            "skills_text": None,
            "experience_years": experience,
            "category": category,
            "english_level": text(row["English Level"], "english_level"),
        }
    else:
        label = row["Exp Years"]
        if not missing(label) and label not in EXPERIENCE:
            diagnostics["unmapped_job_experience_labels"] += 1
        result = {
            "job_id": source_id,
            "title": text(row["Position"], "title", required=True, nonblank=True),
            "description": text(row["Long Description"], "description", required=True),
            "required_skills_text": None,
            "experience_required": EXPERIENCE.get(label),
            "category": category,
        }
    return {**result, "updated_at": updated_at, "is_deleted": False}


def inspect_parquet(entity, path):
    with pq.ParquetFile(path) as file:
        source_schema = file.schema_arrow
        row_count = file.metadata.num_rows
        for field, expected in INPUTS[entity].items():
            position = source_schema.get_field_index(field)
            if position < 0 or source_schema.field(position).type != expected:
                raise ValueError(
                    f"{path.name}: expected exactly one {field!r} column of type {expected}"
                )
    with path.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    return {
        "name": path.name,
        "sha256": digest,
        "parquet_rows": row_count,
        "schema": {field.name: str(field.type) for field in source_schema},
    }


def parquet_rows(path, columns, positions, batch_size):
    if positions == []:
        return
    offset = cursor = 0
    with pq.ParquetFile(path) as file:
        for batch in file.iter_batches(batch_size=batch_size, columns=list(columns)):
            end = offset + len(batch)
            if positions is None:
                yield from batch.to_pylist()
            else:
                stop = bisect_left(positions, end, lo=cursor)
                if stop > cursor:
                    yield from batch.take(
                        [pos - offset for pos in positions[cursor:stop]]
                    ).to_pylist()
                cursor = stop
                if cursor == len(positions):
                    break
            offset = end


def csv_line(values):
    # PostgreSQL CSV treats unquoted empty as NULL and quoted empty as empty text.
    return (
        ",".join(
            "" if value is None else '"' + str(value).replace('"', '""') + '"' for value in values
        )
        + "\n"
    )


def stage_rows(entity, paths, database, updated_at, limit, batch_size, seed):
    rejected = Counter()
    missing_input = Counter(dict.fromkeys(INPUTS[entity], 0))
    diagnostics = Counter()
    shards = [inspect_parquet(entity, path) for path in paths]
    total = sum(shard["parquet_rows"] for shard in shards)
    positions = (
        sorted(random.Random(f"{seed}:{entity}").sample(range(total), limit))
        if limit is not None and limit < total
        else None
    )
    scanned = 0
    offset = cursor = 0
    database.execute(
        "CREATE TABLE records (sequence INTEGER PRIMARY KEY, id TEXT UNIQUE, payload TEXT, "
        "occurrences INTEGER NOT NULL DEFAULT 1, conflict INTEGER NOT NULL DEFAULT 0)"
    )
    for path, shard in zip(paths, shards, strict=True):
        end = offset + shard["parquet_rows"]
        selected = None
        if positions is not None:
            stop = bisect_left(positions, end, lo=cursor)
            selected = [pos - offset for pos in positions[cursor:stop]]
            cursor = stop
        shard_rows = 0
        for row in parquet_rows(path, INPUTS[entity], selected, batch_size):
            shard_rows += 1
            missing_input.update(field for field, value in row.items() if missing(value))
            try:
                mapped = map_row(entity, row, updated_at, diagnostics)
            except RejectedRecordError as error:
                rejected[str(error)] += 1
                continue
            database.execute(
                """
                INSERT INTO records (id, payload) VALUES (?, ?)
                ON CONFLICT(id) DO UPDATE SET
                  occurrences = occurrences + 1,
                  conflict = conflict OR records.payload <> excluded.payload
                """,
                (row["id"], json.dumps(mapped, ensure_ascii=False, allow_nan=False)),
            )
        database.commit()
        scanned += shard_rows
        shard["scanned_rows"] = shard_rows
        offset = end
    final_count, duplicate_count, conflicting_ids, conflicting_rows = database.execute(
        """
        SELECT count(*) FILTER (WHERE conflict = 0),
               coalesce(sum(occurrences - 1) FILTER (WHERE conflict = 0), 0),
               count(*) FILTER (WHERE conflict = 1),
               coalesce(sum(occurrences) FILTER (WHERE conflict = 1), 0)
        FROM records
        """
    ).fetchone()
    if conflicting_rows:
        rejected["conflicting_id"] = conflicting_rows
    return {
        "inputs": shards,
        "scanned_rows": scanned,
        "missing_input": dict(missing_input),
        "diagnostics": dict(diagnostics),
        "duplicate_rows_dropped": duplicate_count,
        "conflicting_ids": conflicting_ids,
        "rejected_rows": sum(rejected.values()),
        "rejected_by_reason": dict(rejected),
        "final_rows": final_count,
    }


def write_csv(database, path, columns):
    nulls = Counter(dict.fromkeys(columns, 0))
    blanks = Counter(dict.fromkeys(columns, 0))
    with path.open("w", encoding="utf-8", newline="") as stream:
        stream.write(csv_line(columns))
        for (payload,) in database.execute(
            "SELECT payload FROM records WHERE conflict = 0 ORDER BY sequence"
        ):
            row = json.loads(payload)
            nulls.update(field for field, value in row.items() if value is None)
            blanks.update(
                field
                for field, value in row.items()
                if isinstance(value, str) and not value.strip()
            )
            stream.write(csv_line(row[field] for field in columns))
    return {"null_output": dict(nulls), "blank_output": dict(blanks)}


def prepare(inputs, output, updated_at, limit, batch_size, *, seed=DEFAULT_SAMPLE_SEED):
    output = output.resolve()
    if output.exists():
        raise FileExistsError(f"Output already exists: {output}")
    output.parent.mkdir(parents=True, exist_ok=True)
    report = {
        "mode": "sample" if limit is not None else "full",
        "input_limit_per_table": limit,
        "simulated_updated_at": updated_at,
        "tables": {},
    }
    if limit is not None:
        report["sampling"] = {"method": "seeded_random_without_replacement", "seed": seed}
    with TemporaryDirectory(dir=output.parent, prefix=".djinni-") as scratch:
        staging = Path(scratch) / "output"
        staging.mkdir()
        for entity, paths in inputs.items():
            with closing(sqlite3.connect(Path(scratch) / f"{entity}.sqlite")) as database:
                database.execute("PRAGMA cache_size = -8192")
                stats = stage_rows(entity, paths, database, updated_at, limit, batch_size, seed)
                columns = list(schema(f"app.{entity}")["properties"])
                stats.update(write_csv(database, staging / f"{entity}.csv", columns))
            report["tables"][f"app.{entity}"] = stats
        (staging / "report.json").write_text(json.dumps(report, indent=2) + "\n")
        staging.rename(output)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--candidates", nargs="+", type=Path, required=True)
    parser.add_argument("--jobs", nargs="+", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--updated-at", type=utc, required=True, help="Explicit simulated UTC timestamp"
    )
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--sample", type=int, metavar="ROWS", help="Random input rows per table")
    mode.add_argument("--full", action="store_true")
    parser.add_argument(
        "--seed", type=int, default=DEFAULT_SAMPLE_SEED, help="Sample seed (default: 42)"
    )
    parser.add_argument("--batch-size", type=int, default=1024)
    args = parser.parse_args()
    if args.batch_size < 1 or (args.sample is not None and args.sample < 1):
        parser.error("Sample size and batch size must be positive")
    report = prepare(
        {"candidates": args.candidates, "jobs": args.jobs},
        args.output,
        args.updated_at.isoformat(),
        args.sample,
        args.batch_size,
        seed=args.seed,
    )
    for table, stats in report["tables"].items():
        print(
            f"{table}: scanned={stats['scanned_rows']} final={stats['final_rows']} "
            f"rejected={stats['rejected_rows']} duplicates_dropped={stats['duplicate_rows_dropped']}"
        )
    print(f"Report: {args.output / 'report.json'}")


if __name__ == "__main__":
    main()
