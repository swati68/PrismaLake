"""Publication digest (`content_sha256`) of a run's matches, as ADR 1 D6 defines it.

1. Canonical row: the twelve `lake.matches` contract columns as compact JSON with
   sorted keys, shortest round-trip floats, nulls as `null` and `computed_at` as
   UTC ISO-8601 with microseconds, encoded as UTF-8.
2. Row hash: SHA-256 of the canonical row.
3. Job hash: SHA-256 of the job's row hashes (hex), one per line, in
   `(rank, candidate_id, row hash)` order; the row hash breaks ties, so rows that
   share a rank and candidate still give one digest.
4. Bucket: the first two hex characters of SHA-256(`job_id`, UTF-8), 256 buckets.
5. Bucket hash: SHA-256 of the bucket's `"<job_id>:<job hash>"` lines, sorted by
   `job_id` and joined by `"\\n"`.
6. Run digest: SHA-256 of the `"<bucket>:<bucket hash>"` lines of the non-empty
   buckets, sorted by bucket and joined by `"\\n"`. A run with no rows has no
   buckets, so its digest is SHA-256 of zero bytes (`EMPTY_RUN_DIGEST`).

The pure-Python path and the Spark path share every hashing function, so Spark's
own JSON and float formatting never affect the digest. The Spark path hashes jobs
and buckets on executors; at most 256 bucket hashes reach the driver, however many
jobs the run has.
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
_NULLABLE = {
    name for name, spec in schema("lake.matches")["properties"].items() if "null" in spec["type"]
}
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_COMPUTED_AT_MICROS = "computed_at_micros"
_BUCKET_HEX_CHARACTERS = 2
BUCKET_COUNT = 16**_BUCKET_HEX_CHARACTERS
EMPTY_RUN_DIGEST = hashlib.sha256(b"").hexdigest()


class MatchTypeError(TypeError):
    """A match value has a type its contract column does not allow; it is never converted."""

    def __init__(self, name: str, value):
        super().__init__(f"{name} cannot hold {type(value).__name__} value {value!r}")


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


def compute_run_digest_from_rows(rows: Iterable[Mapping]) -> str:
    """Digest plain rows in one process; for fixtures, tests and small inputs."""
    rows_by_job = defaultdict(list)
    for row in rows:
        rows_by_job[row["job_id"]].append(row)
    job_hashes_by_bucket = defaultdict(list)
    for job_id, job_rows in rows_by_job.items():
        job_hashes_by_bucket[assign_bucket(job_id)].append((job_id, hash_job_rows(job_rows)))
    return combine_bucket_hashes(
        (bucket, hash_bucket(job_hashes)) for bucket, job_hashes in job_hashes_by_bucket.items()
    )


def compute_run_digest(frame) -> str:
    """Digest a Spark DataFrame of matches; at most 256 `(bucket, bucket_hash)` rows reach the driver.

    UTC guarantee: `computed_at` leaves Spark as `unix_micros(computed_at)`, the
    instant's microseconds since the epoch, which does not depend on the session
    or executor time zone. Executors rebuild an aware UTC datetime from it.
    """
    from pyspark.sql import functions as sf

    columns = [
        _reject_nan(sf, name) if _SPARK_TYPES[name] == "DOUBLE" else sf.col(name)
        for name in MATCH_COLUMNS
        if name != "computed_at"
    ]
    prepared = frame.select(*columns, sf.unix_micros("computed_at").alias(_COMPUTED_AT_MICROS))
    job_hashes = prepared.groupBy("job_id").applyInPandas(
        _hash_job_frame, schema="bucket STRING, job_id STRING, job_hash STRING"
    )
    bucket_hashes = job_hashes.groupBy("bucket").applyInPandas(
        _hash_bucket_frame, schema="bucket STRING, bucket_hash STRING"
    )
    return combine_bucket_hashes((row.bucket, row.bucket_hash) for row in bucket_hashes.collect())


def hash_job_rows(rows: Iterable[Mapping]) -> str:
    """Hash one job's rows in `(rank, candidate_id, row hash)` order."""
    hashed = [
        (row["rank"], row["candidate_id"], hashlib.sha256(encode_row_canonically(row)).hexdigest())
        for row in rows
    ]
    return _hash_lines(row_hash for _, _, row_hash in sorted(hashed))


def assign_bucket(job_id: str) -> str:
    """Return the job's bucket: the first two hex characters of SHA-256 of its ID."""
    return hashlib.sha256(job_id.encode("utf-8")).hexdigest()[:_BUCKET_HEX_CHARACTERS]


def hash_bucket(job_hashes: Iterable[tuple[str, str]]) -> str:
    """Hash one bucket's `(job_id, job_hash)` pairs, sorted by `job_id`."""
    return _hash_lines(f"{job_id}:{job_hash}" for job_id, job_hash in sorted(job_hashes))


def combine_bucket_hashes(bucket_hashes: Iterable[tuple[str, str]]) -> str:
    """Combine the non-empty buckets' `(bucket, bucket_hash)` pairs into the run digest."""
    return _hash_lines(f"{bucket}:{bucket_hash}" for bucket, bucket_hash in sorted(bucket_hashes))


def _hash_lines(lines: Iterable[str]) -> str:
    return hashlib.sha256("\n".join(lines).encode("utf-8")).hexdigest()


def _canonical_value(name: str, value):
    if value is None:
        if name in _NULLABLE:
            return None
        raise MatchTypeError(name, value)
    spark_type = _SPARK_TYPES[name]
    if spark_type == "TIMESTAMP":
        if not isinstance(value, str | datetime):
            raise MatchTypeError(name, value)
        return _utc_text(value)
    if spark_type == "DOUBLE":
        if isinstance(value, bool) or not isinstance(value, float | int):
            raise MatchTypeError(name, value)
        return _finite_float(name, value)
    if spark_type == "INT":
        if isinstance(value, bool) or not isinstance(value, int):
            raise MatchTypeError(name, value)
        return value
    if not isinstance(value, str):
        raise MatchTypeError(name, value)
    return value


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
    job_id = rows[0]["job_id"]
    return pd.DataFrame(
        {"bucket": [assign_bucket(job_id)], "job_id": [job_id], "job_hash": [hash_job_rows(rows)]}
    )


def _hash_bucket_frame(bucket_frame):
    import pandas as pd

    job_hashes = zip(bucket_frame["job_id"], bucket_frame["job_hash"], strict=True)
    return pd.DataFrame(
        {"bucket": [bucket_frame["bucket"].iloc[0]], "bucket_hash": [hash_bucket(job_hashes)]}
    )


def _row_from_record(record: dict) -> dict:
    row = {
        name: _python_scalar(value) for name, value in record.items() if name != _COMPUTED_AT_MICROS
    }
    micros = record[_COMPUTED_AT_MICROS]
    row["computed_at"] = None if micros is None else _EPOCH + timedelta(microseconds=int(micros))
    return row


def _python_scalar(value):
    # pandas may hand back NumPy scalars; .item() gives the Python value of the same type.
    return value.item() if hasattr(value, "item") else value
