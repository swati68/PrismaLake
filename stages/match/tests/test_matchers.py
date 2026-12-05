"""Candidate-pair generation of each strategy behind the shared interface."""

from helpers import CANDIDATE_SCHEMA, JOB_SCHEMA, unit

from stages.match.matchers.registry import MATCHERS

SETTINGS = {"lsh": {"bucket_length": 0.1, "num_hash_tables": 8, "max_distance": 1.1, "seed": 7}}


def frames(spark):
    jobs = spark.createDataFrame(
        [("j1", ["python"], 1.0, unit(1, 0, 0), 1.0), ("j2", ["java"], 1.0, unit(0, 1, 0), 1.0)],
        JOB_SCHEMA,
    )
    candidates = spark.createDataFrame(
        [
            ("c1", ["python"], 1.0, unit(1, 0.05, 0), 1.0),
            ("c2", ["java", "sql"], 1.0, unit(0, 1, 0.05), 1.0),
            ("c3", ["cooking"], 1.0, unit(0, 0, 1), 1.0),
        ],
        CANDIDATE_SCHEMA,
    )
    return jobs, candidates


def pairs(spark, name):
    jobs, candidates = frames(spark)
    frame = MATCHERS[name].generate_pairs(jobs, candidates, SETTINGS)
    assert frame.columns == ["job_id", "candidate_id"]
    return {(r.job_id, r.candidate_id) for r in frame.collect()}


def test_registry_has_three_strategies():
    assert set(MATCHERS) == {"lsh", "keyword", "exact"}
    assert MATCHERS["keyword"].components == ("skill", "experience")


def test_exact_scores_every_pair(spark):
    assert len(pairs(spark, "exact")) == 6


def test_keyword_requires_a_shared_skill(spark):
    assert pairs(spark, "keyword") == {("j1", "c1"), ("j2", "c2")}


def test_lsh_finds_near_vectors_and_drops_far_ones(spark):
    found = pairs(spark, "lsh")
    assert ("j1", "c1") in found and ("j2", "c2") in found
    assert ("j1", "c3") not in found
