"""Pure Spark transformations for scoring and ranking candidate-job pairs.

Formula (weights from ``matching.weights`` in config):

* semantic_score = max(0, cosine(job embedding, candidate embedding))
* skill_score = share of the job's skills the candidate has; null if the job
  lists no skills
* experience_score = min(1, candidate years / required years); 1 when nothing
  is required; null if either value is missing
* final_score = weighted mean of the components the matcher uses that are not
  null, rounded to SCORE_DECIMALS (so reruns produce identical ties)

Uncertainty range [score_low, score_high]: a plausible range, not a calibrated
interval. A missing component could be anything in [0, 1]; the skill component
widens with extraction uncertainty c = min(job, candidate extraction_confidence)
to [skill * c, skill + (1 - skill) * (1 - c)]. The range always contains
final_score.

Ranking within each job: final_score descending, then candidate_id ascending;
contiguous 1-based ranks; at most top_k rows, no padding.
"""

from __future__ import annotations

from pyspark.sql import Window
from pyspark.sql import functions as sf

COMPONENTS = ("semantic", "skill", "experience")
SCORE_DECIMALS = 6
_SCALE = 10**SCORE_DECIMALS
OUTPUT_COLUMNS = (
    "run_id",
    "job_id",
    "candidate_id",
    "matcher",
    "semantic_score",
    "skill_score",
    "experience_score",
    "final_score",
    "score_low",
    "score_high",
    "rank",
    "computed_at",
)


def validate_weights(weights) -> dict[str, float]:
    if not isinstance(weights, dict) or set(weights) != set(COMPONENTS):
        raise ValueError(f"matching.weights must set exactly {COMPONENTS}")
    values = {name: float(weights[name]) for name in COMPONENTS}
    if any(value < 0 for value in values.values()) or sum(values.values()) <= 0:
        raise ValueError("matching.weights must be nonnegative with a positive total")
    return values


def sample_jobs(jobs, max_jobs: int | None):
    """Deterministic job sample for baselines: lowest hash of job_id first."""
    if max_jobs is None:
        return jobs
    if int(max_jobs) < 1:
        raise ValueError("baseline_job_sample must be positive or null")
    order = Window.orderBy(sf.xxhash64("job_id"), "job_id")
    return (
        jobs.withColumn("_order", sf.row_number().over(order))
        .where(sf.col("_order") <= int(max_jobs))
        .drop("_order")
    )


def _dot(left: str, right: str):
    return sf.aggregate(
        sf.zip_with(left, right, lambda x, y: x * y), sf.lit(0.0), lambda a, x: a + x
    )


def _clip(column):
    """Clamp to [0, 1], keeping null (Spark's least/greatest would drop it)."""
    return sf.when(column.isNull(), sf.lit(None)).otherwise(
        sf.least(sf.lit(1.0), sf.greatest(sf.lit(0.0), column))
    )


def attach_entities(pairs, jobs, candidates):
    """Join pair IDs to the job and candidate attributes used for scoring."""
    job_side = jobs.select(
        "job_id",
        sf.col("skills").alias("j_skills"),
        sf.col("extraction_confidence").alias("j_conf"),
        sf.col("embedding").alias("j_emb"),
        sf.col("experience_required").alias("j_exp"),
    )
    candidate_side = candidates.select(
        "candidate_id",
        sf.col("skills").alias("c_skills"),
        sf.col("extraction_confidence").alias("c_conf"),
        sf.col("embedding").alias("c_emb"),
        sf.col("experience_years").alias("c_exp"),
    )
    return pairs.join(job_side, "job_id").join(candidate_side, "candidate_id")


def component_scores(joined):
    """Add point and range columns for every component."""
    job_skill_count = sf.size("j_skills")
    skill = sf.when(
        job_skill_count > 0,
        sf.size(sf.array_intersect("j_skills", "c_skills")) / job_skill_count,
    )
    experience = (
        sf.when(sf.col("j_exp").isNull() | sf.col("c_exp").isNull(), sf.lit(None))
        .when(sf.col("j_exp") <= 0, sf.lit(1.0))
        .otherwise(sf.least(sf.lit(1.0), sf.col("c_exp") / sf.col("j_exp")))
    )
    certainty = sf.least("j_conf", "c_conf")
    return (
        joined.withColumn("semantic", _clip(_dot("j_emb", "c_emb")))
        .withColumn("skill", _clip(skill))
        .withColumn("experience", _clip(experience))
        .withColumn("semantic_low", sf.col("semantic"))
        .withColumn("semantic_high", sf.col("semantic"))
        .withColumn("skill_low", sf.col("skill") * certainty)
        .withColumn("skill_high", sf.col("skill") + (1 - sf.col("skill")) * (1 - certainty))
        .withColumn("experience_low", sf.col("experience"))
        .withColumn("experience_high", sf.col("experience"))
    )


def combine_scores(scored, weights: dict[str, float], used: tuple[str, ...]):
    """Weighted final score and range over the components this matcher uses."""
    total = sum(weights[name] for name in used)
    if total <= 0:
        raise ValueError(f"Components {used} have zero total weight")
    present_weight = sum(
        (sf.when(sf.col(name).isNotNull(), sf.lit(weights[name])).otherwise(0.0) for name in used),
        sf.lit(0.0),
    )
    weighted = sum(
        (sf.coalesce(sf.col(name), sf.lit(0.0)) * weights[name] for name in used), sf.lit(0.0)
    )
    low = sum(
        (sf.coalesce(sf.col(f"{n}_low"), sf.lit(0.0)) * weights[n] for n in used), sf.lit(0.0)
    )
    high = sum(
        (sf.coalesce(sf.col(f"{n}_high"), sf.lit(1.0)) * weights[n] for n in used), sf.lit(0.0)
    )
    final = sf.when(present_weight > 0, weighted / present_weight).otherwise(sf.lit(0.0))
    final = sf.round(_clip(final), SCORE_DECIMALS)
    low = _clip(sf.floor(_clip(low / total) * _SCALE) / _SCALE)
    high = _clip(sf.ceil(_clip(high / total) * _SCALE) / _SCALE)
    result = scored.withColumn("final_score", final)
    return result.withColumn("score_low", sf.least(low, sf.col("final_score"))).withColumn(
        "score_high", sf.greatest(high, sf.col("final_score"))
    )


def rank_top_k(scored, top_k: int):
    order = Window.partitionBy("job_id").orderBy(sf.desc("final_score"), sf.asc("candidate_id"))
    return scored.withColumn("rank", sf.row_number().over(order)).where(sf.col("rank") <= top_k)


def score_and_rank(pairs, jobs, candidates, *, weights, used, top_k: int):
    """Full scoring pipeline for one matcher's candidate pairs."""
    scored = component_scores(attach_entities(pairs.distinct(), jobs, candidates))
    return rank_top_k(combine_scores(scored, weights, used), top_k)


def to_contract(ranked, *, run_id: str, matcher: str, used: tuple[str, ...], computed_at):
    """Select contract columns; components a matcher does not use are null."""
    columns = {
        f"{name}_score": (sf.col(name) if name in used else sf.lit(None)).cast("double")
        for name in COMPONENTS
    }
    return ranked.select(
        sf.lit(run_id).alias("run_id"),
        "job_id",
        "candidate_id",
        sf.lit(matcher).alias("matcher"),
        *(expr.alias(name) for name, expr in columns.items()),
        sf.col("final_score").cast("double"),
        sf.col("score_low").cast("double"),
        sf.col("score_high").cast("double"),
        sf.col("rank").cast("int"),
        sf.lit(computed_at).cast("timestamp").alias("computed_at"),
    ).select(*OUTPUT_COLUMNS)
