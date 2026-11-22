"""Official row schemas, cross-field validation, and Spark type conversion."""

from __future__ import annotations

import json
import math
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker

from common.config import ROOT

SCHEMAS = ROOT / "contracts" / "schemas"


def schema(table: str) -> dict:
    path = SCHEMAS / f"{table.replace('.', '_')}.schema.json"
    if path.parent != SCHEMAS or not path.is_file():
        raise ValueError(f"Unknown table contract: {table}")
    return json.loads(path.read_text())


def utc(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None or parsed.utcoffset().total_seconds() != 0:
        raise ValueError("Timestamps must explicitly use UTC")
    return parsed.astimezone(timezone.utc)


def validate_row(table: str, row: dict) -> None:
    definition = schema(table)
    Draft202012Validator(definition, format_checker=FormatChecker()).validate(row)
    for name, spec in definition["properties"].items():
        value = row[name]
        if value is not None and spec.get("format") == "date-time":
            utc(value)
        if isinstance(value, float) and not math.isfinite(value):
            raise ValueError(f"{name} must be finite")
    if "embedding" in row:
        if not all(math.isfinite(x) for x in row["embedding"]):
            raise ValueError("Embedding elements must be finite")
        if not math.isclose(sum(x * x for x in row["embedding"]), 1.0, abs_tol=1e-6):
            raise ValueError("Embedding must have unit L2 norm")
    if "final_score" in row and not row["score_low"] <= row["final_score"] <= row["score_high"]:
        raise ValueError("Score range must contain final_score")
    if "finished_at" in row and utc(row["finished_at"]) < utc(row["started_at"]):
        raise ValueError("Manifest finish precedes start")


def validate_rows(table: str, rows: list[dict]) -> None:
    definition = schema(table)
    keys = [definition["x-primary-key"], *definition.get("x-unique-keys", [])]
    seen = [set() for _ in keys]
    for row in rows:
        validate_row(table, row)
        for key, found in zip(keys, seen):
            value = tuple(row[name] for name in key)
            if value in found:
                raise ValueError(f"Duplicate {table} key: {key}")
            found.add(value)
    if "final_score" in definition["properties"]:
        groups = defaultdict(list)
        for row in rows:
            groups[row["run_id"], row["job_id"], row["matcher"]].append(row)
        for group in groups.values():
            ranked = sorted(group, key=lambda row: row["rank"])
            if [row["rank"] for row in ranked] != list(range(1, len(group) + 1)):
                raise ValueError("Ranks must be contiguous from 1")
            if ranked != sorted(group, key=lambda row: (-row["final_score"], row["candidate_id"])):
                raise ValueError("Ranks must follow descending score, then candidate_id")


def read_jsonl(path: str | Path) -> list[dict]:
    return [json.loads(line) for line in Path(path).read_text().splitlines() if line.strip()]


def spark_schema(table: str):
    from pyspark.sql.types import StructField, StructType, _parse_datatype_string

    return StructType(
        [
            StructField(name, _parse_datatype_string(spec["x-spark-type"]), "null" in spec["type"])
            for name, spec in schema(table)["properties"].items()
        ]
    )


def spark_rows(table: str, rows: list[dict]) -> list[tuple]:
    definition = schema(table)
    validate_rows(table, rows)
    return [
        tuple(
            utc(row[name])
            if spec.get("format") == "date-time" and row[name] is not None
            else row[name]
            for name, spec in definition["properties"].items()
        )
        for row in rows
    ]
