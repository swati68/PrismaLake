"""Exact baseline: score every candidate for each (sampled) job. Evaluation only."""

from __future__ import annotations

from stages.match.matchers.base import Matcher


def exact_pairs(jobs, candidates, settings: dict):
    return jobs.select("job_id").crossJoin(candidates.select("candidate_id"))


EXACT = Matcher(
    name="exact",
    components=("semantic", "skill", "experience"),
    uses_job_sample=True,
    generate_pairs=exact_pairs,
)
