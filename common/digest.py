"""Publication digest (`content_sha256`) of a run's matches, as ADR 1 D6 defines it.

1. Canonical row: the twelve `lake.matches` contract columns as compact JSON with
   sorted keys, shortest round-trip floats, nulls as `null` and `computed_at` as
   UTC ISO-8601 with microseconds, encoded as UTF-8.
2. Row hash: SHA-256 of the canonical row.
3. Eight words: the row hash's 32 bytes read as eight big-endian unsigned 32-bit
   integers, `w_i = int.from_bytes(hash[4*i:4*i+4], "big")`.
4. Nine sums: the run's row count and, for each word position, the exact sum of
   that word over every row.
5. Run digest: SHA-256 of `"<count>:<s0>:...:<s7>"` (base-10, ASCII). A run with
   no rows has count and sums zero (`EMPTY_RUN_DIGEST`).

Addition is commutative and associative, so the digest ignores row order and
partitioning, and a duplicated row changes the count. The pure-Python path and
the Spark path share every hashing function, so Spark's own JSON and float
formatting never affect the digest. In Spark, one row of nine numbers reaches the
driver; no rows are shuffled.
"""

from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Iterable, Mapping, Sequence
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
WORD_COUNT = 8
_WORD_BYTES = 4
_WORD_COLUMNS = tuple(f"word_{index}" for index in range(WORD_COUNT))
_WORD_SCHEMA = ", ".join(f"{name} LONG" for name in _WORD_COLUMNS)
_SUM_TYPE = "decimal(38,0)"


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
    count = 0
    word_sums = [0] * WORD_COUNT
    for row in rows:
        count += 1
        for index, word in enumerate(hash_row_words(row)):
            word_sums[index] += word
    return combine_word_sums(count, word_sums)


def compute_run_digest(frame) -> str:
    """Digest a Spark DataFrame of matches; one row reaches the driver; no rows are shuffled.

    UTC guarantee: `computed_at` leaves Spark as `unix_micros(computed_at)`, the
    instant's microseconds since the epoch, which does not depend on the session
    or executor time zone. Executors rebuild an aware UTC datetime from it.
    """
    (totals,) = aggregate_row_words(frame).collect()
    word_sums = [int(totals[f"word_sum_{index}"]) for index in range(WORD_COUNT)]
    return combine_word_sums(int(totals.row_count), word_sums)


def aggregate_row_words(frame):
    """Return one row: `row_count` and the exact sums `word_sum_0` ... `word_sum_7`.

    Executors hash rows and add up partial sums; only those partial results move,
    to one partition, for the final sum. Sums are exact `DECIMAL(38,0)`: each
    word is below 2**32, so they stay exact up to about 10**38 / 2**32, or
    2.3 * 10**28 rows. An empty frame gives zeros.
    """
    from pyspark.sql import functions as sf

    columns = [
        _reject_nan(sf, name) if _SPARK_TYPES[name] == "DOUBLE" else sf.col(name)
        for name in MATCH_COLUMNS
        if name != "computed_at"
    ]
    prepared = frame.select(*columns, sf.unix_micros("computed_at").alias(_COMPUTED_AT_MICROS))
    words = prepared.mapInPandas(_hash_batches, schema=_WORD_SCHEMA)
    zero = sf.lit(0).cast(_SUM_TYPE)
    return words.agg(
        sf.count(sf.lit(1)).alias("row_count"),
        *[
            sf.coalesce(sf.sum(sf.col(f"word_{index}").cast(_SUM_TYPE)), zero).alias(
                f"word_sum_{index}"
            )
            for index in range(WORD_COUNT)
        ],
    )


def hash_row_words(row: Mapping) -> tuple[int, ...]:
    """Split the row's SHA-256 into eight big-endian unsigned 32-bit words."""
    digest = hashlib.sha256(encode_row_canonically(row)).digest()
    return tuple(
        int.from_bytes(digest[start : start + _WORD_BYTES], "big")
        for start in range(0, WORD_COUNT * _WORD_BYTES, _WORD_BYTES)
    )


def combine_word_sums(count: int, word_sums: Sequence[int]) -> str:
    """Return the run digest: SHA-256 of the row count and the eight word sums."""
    if len(word_sums) != WORD_COUNT:
        raise ValueError(f"The run digest needs {WORD_COUNT} word sums, got {len(word_sums)}")
    text = ":".join(str(value) for value in (count, *word_sums))
    return hashlib.sha256(text.encode("ascii")).hexdigest()


EMPTY_RUN_DIGEST = combine_word_sums(0, (0,) * WORD_COUNT)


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


def _hash_batches(batches):
    import pandas as pd

    for batch in batches:
        records = batch.astype(object).where(batch.notna(), None).to_dict("records")
        words = [hash_row_words(_row_from_record(record)) for record in records]
        yield pd.DataFrame(words, columns=list(_WORD_COLUMNS), dtype="int64")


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
