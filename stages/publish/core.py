"""Publish business rules: the LSH slice, the audit (ADR 1 D3–D5) and the ledger decision.

Pure DataFrame transformations and decisions; reading and writing tables lives in
run.py and serving.py.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum

from pyspark.sql import functions as F  # noqa: N812 (the PySpark convention)

from common.contracts import schema, spark_schema

PUBLISHED_MATCHER = "lsh"
MATCH_COLUMNS = tuple(schema("lake.matches")["properties"])
_NULLABLE_SCORES = ("semantic_score", "skill_score", "experience_score")
_REQUIRED_SCORES = ("final_score", "score_low", "score_high")
_REQUIRED_TEXT = ("run_id", "job_id", "candidate_id", "matcher", "computed_at")


class PublicationDecision(Enum):
    PUBLISH = "publish"
    ALREADY_PUBLISHED = "already_published"
    CONFLICTING_DIGEST = "conflicting_digest"


class AuditFailedError(ValueError):
    """The run's LSH rows broke at least one audit rule; nothing was published."""

    def __init__(self, run_id: str, report: AuditReport):
        failures = ", ".join(f"{rule}={report.violations[rule]}" for rule in report.failed_rules)
        super().__init__(f"Audit failed for run {run_id}: {failures}")
        self.report = report


class ConflictingDigestError(ValueError):
    """The run is already published with different content; published runs are immutable."""

    def __init__(self, run_id: str):
        super().__init__(
            f"Run {run_id} is already published with a different digest; "
            "recompute under a new run_id"
        )


@dataclass(frozen=True)
class AuditReport:
    row_count: int
    violations: dict[str, int]

    @property
    def failed_rules(self) -> list[str]:
        return [rule for rule, count in self.violations.items() if count]


def select_lsh_rows(matches, run_id: str):
    """Keep only the run's LSH slice: the only matcher that is published and served."""
    return matches.where(
        (F.col("run_id") == F.lit(run_id)) & (F.col("matcher") == F.lit(PUBLISHED_MATCHER))
    )


def audit_matches(matches, candidates, jobs) -> AuditReport:
    """Count violations of every ADR 1 D5 rule with Spark aggregations; collect no rows."""
    type_mismatches = count_column_type_mismatches(matches.schema)
    if type_mismatches:
        return AuditReport(
            row_count=matches.count(), violations={"column_type_mismatches": type_mismatches}
        )
    totals = matches.agg(
        F.count(F.lit(1)).alias("row_count"),
        *[_count_where(condition).alias(rule) for rule, condition in _value_rules().items()],
        F.count_distinct("job_id", "candidate_id").alias("distinct_candidates"),
        F.count_distinct("job_id", "rank").alias("distinct_ranks"),
    ).first()
    row_count = totals["row_count"]
    return AuditReport(
        row_count=row_count,
        violations={
            "empty_run": int(row_count == 0),
            "column_type_mismatches": 0,
            **{rule: totals[rule] for rule in _value_rules()},
            "duplicate_candidates": row_count - totals["distinct_candidates"],
            "duplicate_ranks": row_count - totals["distinct_ranks"],
            "unknown_or_deleted_entities": count_unknown_or_deleted_entities(
                matches, candidates, jobs
            ),
        },
    )


def count_column_type_mismatches(frame_schema) -> int:
    """Count contract columns that are missing or carry another type."""
    actual = {field.name: field.dataType for field in frame_schema}
    return sum(actual.get(field.name) != field.dataType for field in spark_schema("lake.matches"))


def count_unknown_or_deleted_entities(matches, candidates, jobs) -> int:
    """Count matches naming a candidate or job that is soft-deleted or absent (ADR 1 D4)."""
    active_candidates = _active_ids(candidates, "candidate_id")
    active_jobs = _active_ids(jobs, "job_id")
    return (
        matches.select("job_id", "candidate_id")
        .join(active_candidates, "candidate_id", "left")
        .join(active_jobs, "job_id", "left")
        .where(F.col("candidate_id_is_active").isNull() | F.col("job_id_is_active").isNull())
        .count()
    )


def decide_publication(published_digest: str | None, digest: str) -> PublicationDecision:
    """Decide from the ledger: absent publishes, same digest is a no-op, different is rejected."""
    if published_digest is None:
        return PublicationDecision.PUBLISH
    if published_digest == digest:
        return PublicationDecision.ALREADY_PUBLISHED
    return PublicationDecision.CONFLICTING_DIGEST


def _value_rules() -> dict:
    nullable_out_of_range = [
        F.col(name).isNotNull() & ~F.col(name).between(0, 1) for name in _NULLABLE_SCORES
    ]
    required_out_of_range = [
        F.col(name).isNull() | ~F.col(name).between(0, 1) for name in _REQUIRED_SCORES
    ]
    rank = schema("lake.matches")["properties"]["rank"]
    low, high = rank["minimum"], rank["maximum"]
    return {
        "missing_required_values": _any(F.col(name).isNull() for name in _REQUIRED_TEXT),
        "scores_out_of_range": _any([*nullable_out_of_range, *required_out_of_range]),
        "ranks_out_of_range": F.col("rank").isNull() | ~F.col("rank").between(low, high),
        "final_score_outside_score_range": (F.col("score_low") > F.col("final_score"))
        | (F.col("final_score") > F.col("score_high")),
    }


def _any(conditions):
    conditions = list(conditions)
    combined = conditions[0]
    for condition in conditions[1:]:
        combined = combined | condition
    return combined


def _count_where(condition):
    # A null condition (from a null operand) counts as no violation; null checks are separate rules.
    return F.coalesce(F.sum(F.when(condition, 1).otherwise(0)), F.lit(0))


def _active_ids(entities, key: str):
    return (
        entities.where(~F.col("is_deleted"))
        .select(key)
        .distinct()
        .withColumn(f"{key}_is_active", F.lit(True))
    )
