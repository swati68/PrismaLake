from datetime import UTC, datetime

import pytest
from pyspark.sql import functions as F  # noqa: N812 (the PySpark convention)
from pyspark.sql.types import StructField, StructType

from common.contracts import spark_schema
from stages.publish.core import (
    PublicationDecision,
    audit_matches,
    decide_publication,
    select_lsh_rows,
)

pytestmark = pytest.mark.integration

COMPUTED_AT = datetime(2026, 11, 18, tzinfo=UTC)


def build_match(job_id="job_001", candidate_id="candidate_001", rank=1, **changes) -> dict:
    row = {
        "run_id": "unit-audit",
        "job_id": job_id,
        "candidate_id": candidate_id,
        "matcher": "lsh",
        "semantic_score": 0.9,
        "skill_score": None,
        "experience_score": 0.7,
        "final_score": 0.8,
        "score_low": 0.7,
        "score_high": 0.9,
        "rank": rank,
        "computed_at": COMPUTED_AT,
    }
    return {**row, **changes}


@pytest.fixture
def match_frame(spark):
    def build(rows: list[dict]):
        # Nullable copy, so tests can supply values the contract forbids.
        schema = StructType(
            [StructField(f.name, f.dataType, True) for f in spark_schema("lake.matches")]
        )
        return spark.createDataFrame([tuple(row[f.name] for f in schema) for row in rows], schema)

    return build


@pytest.fixture
def raw_entities(spark):
    candidates = spark.createDataFrame(
        [("candidate_001", False), ("candidate_002", False), ("candidate_009", True)],
        "candidate_id STRING, is_deleted BOOLEAN",
    )
    jobs = spark.createDataFrame(
        [("job_001", False), ("job_009", True)], "job_id STRING, is_deleted BOOLEAN"
    )
    return candidates, jobs


VALID_ROWS = [build_match(), build_match(candidate_id="candidate_002", rank=2, final_score=0.75)]


def test_valid_rows_pass_every_rule(match_frame, raw_entities):
    report = audit_matches(match_frame(VALID_ROWS), *raw_entities)
    assert report.row_count == 2
    assert report.failed_rules == []
    assert set(report.violations) == {
        "empty_run",
        "column_type_mismatches",
        "missing_required_values",
        "scores_out_of_range",
        "ranks_out_of_range",
        "final_score_outside_score_range",
        "duplicate_candidates",
        "duplicate_ranks",
        "unknown_or_deleted_entities",
    }


@pytest.mark.parametrize(
    ("rows", "rule", "count"),
    [
        ([], "empty_run", 1),
        ([build_match(final_score=1.5, score_high=1.6)], "scores_out_of_range", 1),
        ([build_match(skill_score=-0.1)], "scores_out_of_range", 1),
        ([build_match(score_low=None)], "scores_out_of_range", 1),
        ([build_match(semantic_score=float("nan"))], "scores_out_of_range", 1),
        ([build_match(rank=51)], "ranks_out_of_range", 1),
        ([build_match(rank=0)], "ranks_out_of_range", 1),
        ([build_match(score_low=0.85)], "final_score_outside_score_range", 1),
        ([build_match(computed_at=None)], "missing_required_values", 1),
        ([build_match(), build_match(rank=2)], "duplicate_candidates", 1),
        ([build_match(), build_match(candidate_id="candidate_002")], "duplicate_ranks", 1),
        ([build_match(candidate_id="candidate_009")], "unknown_or_deleted_entities", 1),
        ([build_match(candidate_id="candidate_404")], "unknown_or_deleted_entities", 1),
        ([build_match(job_id="job_009")], "unknown_or_deleted_entities", 1),
    ],
    ids=[
        "no rows",
        "final score above 1",
        "component score below 0",
        "required score null",
        "score NaN",
        "rank 51",
        "rank 0",
        "final score below score_low",
        "computed_at null",
        "repeated candidate in a job",
        "repeated rank in a job",
        "soft-deleted candidate",
        "unknown candidate",
        "soft-deleted job",
    ],
)
def test_each_rule_counts_its_violations(match_frame, raw_entities, rows, rule, count):
    report = audit_matches(match_frame(rows), *raw_entities)
    assert report.violations[rule] == count
    assert report.failed_rules == [rule]


def test_missing_or_mistyped_columns_fail_before_value_rules(match_frame, raw_entities):
    frame = match_frame(VALID_ROWS)
    dropped = frame.drop("score_low")
    retyped = frame.withColumn("rank", F.col("rank").cast("string"))
    for broken in (dropped, retyped):
        report = audit_matches(broken, *raw_entities)
        assert report.failed_rules == ["column_type_mismatches"]
        assert report.violations["column_type_mismatches"] == 1


def test_select_lsh_rows_keeps_only_the_run_lsh_slice(match_frame):
    rows = [
        build_match(),
        build_match(matcher="keyword"),
        build_match(matcher="exact"),
        build_match(run_id="another-run"),
    ]
    selected = select_lsh_rows(match_frame(rows), "unit-audit").collect()
    assert [(row.run_id, row.matcher) for row in selected] == [("unit-audit", "lsh")]


@pytest.mark.parametrize(
    ("published_digest", "decision"),
    [
        (None, PublicationDecision.PUBLISH),
        ("a" * 64, PublicationDecision.ALREADY_PUBLISHED),
        ("b" * 64, PublicationDecision.CONFLICTING_DIGEST),
    ],
)
def test_publication_decision_follows_the_ledger(published_digest, decision):
    assert decide_publication(published_digest, "a" * 64) is decision
