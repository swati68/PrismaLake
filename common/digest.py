"""Publication digest (`content_sha256`) of a run's matches, as ADR 1 D6 defines it.

1. Canonical row: the twelve `lake.matches` contract columns as compact JSON with
   sorted keys, shortest round-trip floats, nulls as `null` and `computed_at` as
   UTC ISO-8601 with microseconds, encoded as UTF-8.
2. Row hash: SHA-256 of the canonical row.
3. Job hash: SHA-256 of the job's row hashes (hex), one per line, in
   `(rank, candidate_id)` order.
4. Run digest: SHA-256 of the `"<job_id>:<job hash>\\n"` lines sorted by `job_id`.

The pure-Python path and the Spark path share `encode_row_canonically`, so Spark's
own JSON and float formatting never affect the digest.
"""

from __future__ import annotations

import hashlib
import json
import math
from collections import defaultdict
from collections.abc import Iterable, Mapping
from datetime import UTC, datetime, timedelta

from common.contracts import schema

MATCH_COLUMNS = tuple(schema("lake.matches")["properties"])
_SPARK_TYPES = {
    name: spec["x-spark-type"] for name, spec in schema("lake.matches")["properties"].items()
}
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_COMPUTED_AT_MICROS = "computed_at_micros"


def encode_row_canonically(row: Mapping) -> bytes:
    """Encode one match as the canonical UTF-8 JSON bytes that the digest hashes."""
    missing = [name for name in MATCH_COLUMNS if name not in row]
    if missing:
        raise ValueError(f"Match row lacks contract columns: {', '.join(missing)}")
    values = {name: _canonical_value(name, row[name]) for name in MATCH_COLUMNS}
    try:
        text = json.dumps(values, sort_keys=True, separators=(",", ":"), allow_nan=False)
    except ValueError as error:
        raise ValueError("Match scores must be finite") from error
    return text.encode("utf-8")


def compute_payload_digest_from_rows(rows: Iterable[Mapping]) -> str:
    """Digest plain rows in one process; for fixtures, tests and small inputs."""
    rows_by_job = defaultdict(list)
    for row in rows:
        rows_by_job[row["job_id"]].append(row)
    return combine_job_hashes(
        (job_id, hash_job_rows(job_rows)) for job_id, job_rows in rows_by_job.items()
    )


def compute_payload_digest(frame) -> str:
    """Digest a Spark DataFrame of matches; only `(job_id, job_hash)` reaches the driver.

    UTC guarantee: `computed_at` leaves Spark as `unix_micros(computed_at)`, the
    instant's microseconds since the epoch, which does not depend on the session
    or executor time zone. Executors rebuild an aware UTC datetime from it.
    """
    from pyspark.sql import functions as F  # noqa: N812 (the PySpark convention)

    columns = [
        _reject_nan(F, name) if _SPARK_TYPES[name] == "DOUBLE" else F.col(name)
        for name in MATCH_COLUMNS
        if name != "computed_at"
    ]
    prepared = frame.select(*columns, F.unix_micros("computed_at").alias(_COMPUTED_AT_MICROS))
    job_hashes = prepared.groupBy("job_id").applyInPandas(
        _hash_job_frame, schema="job_id STRING, job_hash STRING"
    )
    return combine_job_hashes((row.job_id, row.job_hash) for row in job_hashes.collect())


def hash_job_rows(rows: Iterable[Mapping]) -> str:
    """Hash one job's rows in `(rank, candidate_id)` order."""
    ordered = sorted(rows, key=lambda row: (row["rank"], row["candidate_id"]))
    row_hashes = "\n".join(
        hashlib.sha256(encode_row_canonically(row)).hexdigest() for row in ordered
    )
    return hashlib.sha256(row_hashes.encode("utf-8")).hexdigest()


def combine_job_hashes(job_hashes: Iterable[tuple[str, str]]) -> str:
    """Combine `(job_id, job_hash)` pairs into the run digest, sorted by `job_id`."""
    lines = "".join(f"{job_id}:{job_hash}\n" for job_id, job_hash in sorted(job_hashes))
    return hashlib.sha256(lines.encode("utf-8")).hexdigest()


def _canonical_value(name: str, value):
    if value is None:
        return None
    spark_type = _SPARK_TYPES[name]
    if spark_type == "TIMESTAMP":
        return _utc_text(value)
    if spark_type == "DOUBLE":
        return _finite_float(name, value)
    if spark_type == "INT":
        return int(value)
    return str(value)


def _finite_float(name: str, value) -> float:
    number = float(value)
    if not math.isfinite(number):
        raise ValueError(f"{name} must be finite")
    return number


def _utc_text(value) -> str:
    moment = (
        datetime.fromisoformat(value.replace("Z", "+00:00")) if isinstance(value, str) else value
    )
    if not isinstance(moment, datetime) or moment.tzinfo is None:
        raise ValueError("computed_at must carry a time zone; naive timestamps are ambiguous")
    return moment.astimezone(UTC).isoformat(timespec="microseconds")


def _reject_nan(functions, name: str):
    # Arrow hands nulls to pandas as NaN; failing on real NaN keeps that mapping exact.
    column = functions.col(name)
    return (
        functions.when(functions.isnan(column), functions.raise_error(f"{name} must be finite"))
        .otherwise(column)
        .alias(name)
    )


def _hash_job_frame(job_frame):
    import pandas as pd

    records = job_frame.astype(object).where(job_frame.notna(), None).to_dict("records")
    rows = [_row_from_record(record) for record in records]
    return pd.DataFrame({"job_id": [rows[0]["job_id"]], "job_hash": [hash_job_rows(rows)]})


def _row_from_record(record: dict) -> dict:
    row = {name: value for name, value in record.items() if name != _COMPUTED_AT_MICROS}
    micros = record[_COMPUTED_AT_MICROS]
    row["computed_at"] = None if micros is None else _EPOCH + timedelta(microseconds=int(micros))
    return row
