import hashlib
import random
from datetime import UTC, datetime, timedelta, timezone

import pytest

from common.digest import (
    EMPTY_RUN_DIGEST,
    MatchTypeError,
    assign_bucket,
    compute_run_digest_from_rows,
    encode_row_canonically,
)


def build_match(job: int, rank: int, **changes) -> dict:
    row = {
        "run_id": "unit-digest",
        "job_id": f"job_{job:03d}",
        "candidate_id": f"candidate_{rank:03d}",
        "matcher": "lsh",
        "semantic_score": 0.9,
        "skill_score": 0.8,
        "experience_score": 0.7,
        "final_score": 0.85,
        "score_low": 0.8,
        "score_high": 0.9,
        "rank": rank,
        "computed_at": datetime(2026, 11, 18, tzinfo=UTC),
    }
    return {**row, **changes}


ROWS = [build_match(job, rank) for job in range(1, 4) for rank in range(1, 6)]


def test_digest_ignores_row_order():
    shuffled = list(ROWS)
    random.Random(7).shuffle(shuffled)
    assert compute_run_digest_from_rows(shuffled) == compute_run_digest_from_rows(ROWS)


def test_digest_changes_when_one_score_changes():
    changed = [*ROWS[:-1], {**ROWS[-1], "skill_score": 0.81}]
    assert compute_run_digest_from_rows(changed) != compute_run_digest_from_rows(ROWS)


def test_digest_distinguishes_null_from_zero():
    with_null = [*ROWS[:-1], {**ROWS[-1], "experience_score": None}]
    with_zero = [*ROWS[:-1], {**ROWS[-1], "experience_score": 0.0}]
    assert compute_run_digest_from_rows(with_null) != compute_run_digest_from_rows(with_zero)


def test_digest_treats_the_same_instant_at_different_offsets_as_equal():
    offset = timezone(timedelta(hours=3))
    shifted = [{**row, "computed_at": row["computed_at"].astimezone(offset)} for row in ROWS]
    as_text = [{**row, "computed_at": "2026-11-18T03:00:00+03:00"} for row in ROWS]
    expected = compute_run_digest_from_rows(ROWS)
    assert compute_run_digest_from_rows(shifted) == expected
    assert compute_run_digest_from_rows(as_text) == expected


NAIVE_TIMESTAMP = datetime(2026, 11, 18)  # noqa: DTZ001 - naive on purpose: the digest must reject it


@pytest.mark.parametrize(
    "naive", [NAIVE_TIMESTAMP, "2026-11-18T00:00:00"], ids=["datetime", "text"]
)
def test_digest_rejects_naive_timestamps(naive):
    with pytest.raises(ValueError, match="time zone"):
        compute_run_digest_from_rows([build_match(1, 1, computed_at=naive)])


def test_canonical_row_uses_sorted_keys_shortest_floats_and_utc_microseconds():
    encoded = encode_row_canonically(build_match(1, 1, final_score=1, semantic_score=None))
    assert encoded == (
        b'{"candidate_id":"candidate_001","computed_at":"2026-11-18T00:00:00.000000+00:00",'
        b'"experience_score":0.7,"final_score":1.0,"job_id":"job_001","matcher":"lsh",'
        b'"rank":1,"run_id":"unit-digest","score_high":0.9,"score_low":0.8,'
        b'"semantic_score":null,"skill_score":0.8}'
    )


def test_canonical_row_rejects_non_finite_scores():
    with pytest.raises(ValueError):
        encode_row_canonically(build_match(1, 1, skill_score=float("nan")))


def test_canonical_row_requires_every_contract_column():
    row = build_match(1, 1)
    del row["score_low"]
    with pytest.raises(ValueError, match="score_low"):
        encode_row_canonically(row)


def test_digest_is_deterministic_when_rows_tie_on_rank_and_candidate():
    first = build_match(1, 1, final_score=0.85)
    second = build_match(1, 1, final_score=0.86, score_high=0.95)
    expected = compute_run_digest_from_rows([first, second, *ROWS])
    for seed in range(5):
        shuffled = [first, second, *ROWS]
        random.Random(seed).shuffle(shuffled)
        assert compute_run_digest_from_rows(shuffled) == expected


@pytest.mark.parametrize(
    ("column", "value"),
    [
        ("rank", 1.0),
        ("rank", True),
        ("rank", "1"),
        ("rank", None),
        ("job_id", 1),
        ("candidate_id", None),
        ("final_score", "0.85"),
        ("final_score", True),
        ("semantic_score", "0.9"),
        ("computed_at", 1_700_000_000),
    ],
)
def test_canonical_row_rejects_wrong_types(column, value):
    with pytest.raises(MatchTypeError, match=column):
        encode_row_canonically({**build_match(1, 1), column: value})


def test_canonical_row_accepts_integer_scores_as_floats():
    assert encode_row_canonically(build_match(1, 1, score_high=1)) == encode_row_canonically(
        build_match(1, 1, score_high=1.0)
    )


def sha256_hex(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def test_run_digest_follows_the_two_level_bucket_definition():
    # Written out from the definition, independently of the module's helpers.
    job_hashes = {}
    for job_id in sorted({row["job_id"] for row in ROWS}):
        job_rows = sorted(
            (row for row in ROWS if row["job_id"] == job_id),
            key=lambda row: (row["rank"], row["candidate_id"]),
        )
        row_hashes = [hashlib.sha256(encode_row_canonically(row)).hexdigest() for row in job_rows]
        job_hashes[job_id] = sha256_hex("\n".join(row_hashes))
    buckets = {}
    for job_id, job_hash in sorted(job_hashes.items()):
        buckets.setdefault(sha256_hex(job_id)[:2], []).append(f"{job_id}:{job_hash}")
    bucket_lines = [
        f"{bucket}:{sha256_hex(chr(10).join(lines))}" for bucket, lines in buckets.items()
    ]
    expected = sha256_hex("\n".join(sorted(bucket_lines)))
    assert compute_run_digest_from_rows(ROWS) == expected


def test_empty_run_digest_is_the_sha256_of_no_bytes():
    assert compute_run_digest_from_rows([]) == EMPTY_RUN_DIGEST == hashlib.sha256(b"").hexdigest()


def test_bucket_is_the_first_two_hex_characters_of_the_job_id_hash():
    assert assign_bucket("job_001") == sha256_hex("job_001")[:2]
    assert len({assign_bucket(f"job_{index}") for index in range(5000)}) == 256
