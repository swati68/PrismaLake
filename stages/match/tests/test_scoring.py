"""Scoring formula, uncertainty ranges, ranking and tie rule."""

import pytest
from helpers import CANDIDATE_SCHEMA, JOB_SCHEMA, as_json, unit

from common.contracts import validate_rows
from common.evaluation import sample_jobs
from common.matching_config import validate_weights
from stages.match.core import score_and_rank, to_contract

WEIGHTS = {"semantic": 0.5, "skill": 0.3, "experience": 0.2}
ALL = ("semantic", "skill", "experience")


def frames(spark, jobs, candidates):
    return (
        spark.createDataFrame(jobs, JOB_SCHEMA),
        spark.createDataFrame(candidates, CANDIDATE_SCHEMA),
    )


def scored(spark, jobs, candidates, used=ALL, top_k=50):
    job_frame, candidate_frame = frames(spark, jobs, candidates)
    pairs = job_frame.select("job_id").crossJoin(candidate_frame.select("candidate_id"))
    ranked = score_and_rank(
        pairs, job_frame, candidate_frame, weights=WEIGHTS, used=used, top_k=top_k
    )
    return {row.candidate_id: row for row in ranked.collect()}


def test_formula_components_and_weighted_final(spark):
    rows = scored(
        spark,
        [("j1", ["python", "sql"], 1.0, unit(1, 0), 4.0)],
        [("c1", ["python"], 1.0, unit(1, 0), 2.0)],
    )
    row = rows["c1"]
    assert row.semantic == pytest.approx(1.0)
    assert row.skill == pytest.approx(0.5)
    assert row.experience == pytest.approx(0.5)
    assert row.final_score == pytest.approx(0.5 * 1 + 0.3 * 0.5 + 0.2 * 0.5)
    # Full confidence and no missing parts: the range collapses to the point.
    assert row.score_low == pytest.approx(row.final_score)
    assert row.score_high == pytest.approx(row.final_score)


def test_missing_components_are_reweighted_and_widen_the_range(spark):
    rows = scored(
        spark,
        [("j1", [], 0.0, unit(1, 0), None)],
        [("c1", ["java"], 0.5, unit(1, 0), 3.0)],
    )
    row = rows["c1"]
    assert row.skill is None and row.experience is None
    assert row.final_score == pytest.approx(1.0)
    assert row.score_low == pytest.approx(0.5)
    assert row.score_high == pytest.approx(1.0)


def test_extraction_uncertainty_widens_skill_range(spark):
    rows = scored(
        spark,
        [("j1", ["python"], 0.5, unit(1, 0), 0.0)],
        [("c1", [], 0.0, unit(0, 1), 1.0)],
    )
    row = rows["c1"]
    assert row.skill == 0.0
    assert row.score_low <= row.final_score <= row.score_high
    assert row.score_high == pytest.approx(0 + 0.3 * 1.0 + 0.2 * 1.0)


def test_ties_break_by_candidate_id_and_top_k_truncates(spark):
    same = ("x", ["python"], 1.0, unit(1, 0), 5.0)
    candidates = [(cid, *same[1:]) for cid in ("c3", "c1", "c2")]
    job_frame, candidate_frame = frames(
        spark, [("j1", ["python"], 1.0, unit(1, 0), 1.0)], candidates
    )
    pairs = job_frame.select("job_id").crossJoin(candidate_frame.select("candidate_id"))
    ranked = score_and_rank(pairs, job_frame, candidate_frame, weights=WEIGHTS, used=ALL, top_k=2)
    assert [(r.candidate_id, r.rank) for r in ranked.orderBy("rank").collect()] == [
        ("c1", 1),
        ("c2", 2),
    ]


def test_output_rows_satisfy_lake_matches_contract(spark):
    job_frame, candidate_frame = frames(
        spark,
        [("j1", ["python"], 0.8, unit(1, 0), 2.0), ("j2", [], 0.0, unit(0, 1), None)],
        [(f"c{i}", ["python"] if i % 2 else [], 0.6, unit(1, i / 10), float(i)) for i in range(6)],
    )
    pairs = job_frame.select("job_id").crossJoin(candidate_frame.select("candidate_id"))
    for matcher, used in (("exact", ALL), ("keyword", ("skill", "experience"))):
        ranked = score_and_rank(
            pairs, job_frame, candidate_frame, weights=WEIGHTS, used=used, top_k=50
        )
        rows = to_contract(
            ranked, run_id="r1", matcher=matcher, used=used, computed_at="2026-12-05T00:00:00Z"
        )
        output = [as_json(row) for row in rows.collect()]
        validate_rows("lake.matches", output)
        if matcher == "keyword":
            assert all(row["semantic_score"] is None for row in output)


def test_weights_validation():
    assert validate_weights(WEIGHTS) == WEIGHTS
    with pytest.raises(ValueError):
        validate_weights(None)
    with pytest.raises(ValueError):
        validate_weights({"semantic": 1.0})
    with pytest.raises(ValueError):
        validate_weights({"semantic": -1, "skill": 1, "experience": 1})


def test_job_sample_is_deterministic(spark):
    jobs, _ = frames(spark, [(f"j{i}", [], 0.0, unit(1), None) for i in range(20)], [])
    first = {r.job_id for r in sample_jobs(jobs, 5).collect()}
    second = {r.job_id for r in sample_jobs(jobs, 5).collect()}
    assert len(first) == 5 and first == second
    assert sample_jobs(jobs, None).count() == 20
    with pytest.raises(ValueError):
        sample_jobs(jobs, 0)
