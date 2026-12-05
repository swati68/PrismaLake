"""The one interface every matching strategy implements."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

# generate_pairs(jobs, candidates, settings) -> DataFrame[job_id, candidate_id]
PairGenerator = Callable[..., object]


@dataclass(frozen=True)
class Matcher:
    name: str
    # Score components this strategy ranks by (see stages/match/core.py).
    components: tuple[str, ...]
    # Whether this strategy runs on the deterministic baseline job sample.
    uses_job_sample: bool
    generate_pairs: PairGenerator
