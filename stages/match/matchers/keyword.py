"""Keyword baseline: pairs that share at least one extracted skill; no embeddings."""

from __future__ import annotations

from pyspark.sql import functions as sf

from stages.match.matchers.base import Matcher


def keyword_pairs(jobs, candidates, settings: dict):
    job_skills = jobs.select("job_id", sf.explode("skills").alias("skill"))
    candidate_skills = candidates.select("candidate_id", sf.explode("skills").alias("skill"))
    return job_skills.join(candidate_skills, "skill").select("job_id", "candidate_id").distinct()


KEYWORD = Matcher(
    name="keyword",
    components=("skill", "experience"),
    uses_job_sample=True,
    generate_pairs=keyword_pairs,
)
