"""MLlib LSH: bucketed random projections over unit embeddings.

For unit vectors, Euclidean distance d and cosine similarity s satisfy
d^2 = 2 - 2s, so ``max_distance`` 1.1 keeps pairs with cosine >= 0.395.
Settings come from ``matching.lsh`` in config and are tuned for B4.
"""

from __future__ import annotations

from pyspark.ml.feature import BucketedRandomProjectionLSH
from pyspark.ml.functions import array_to_vector
from pyspark.sql import functions as sf

from stages.match.matchers.base import Matcher

REQUIRED_SETTINGS = ("bucket_length", "num_hash_tables", "max_distance", "seed")


def lsh_pairs(jobs, candidates, settings: dict):
    params = settings.get("lsh") or {}
    missing = [name for name in REQUIRED_SETTINGS if name not in params]
    if missing:
        raise ValueError(f"matching.lsh is missing {missing}")
    job_vectors = jobs.select("job_id", array_to_vector("embedding").alias("vector"))
    candidate_vectors = candidates.select(
        "candidate_id", array_to_vector("embedding").alias("vector")
    )
    model = BucketedRandomProjectionLSH(
        inputCol="vector",
        outputCol="hashes",
        bucketLength=float(params["bucket_length"]),
        numHashTables=int(params["num_hash_tables"]),
        seed=int(params["seed"]),
    ).fit(candidate_vectors)
    joined = model.approxSimilarityJoin(
        job_vectors, candidate_vectors, float(params["max_distance"]), distCol="distance"
    )
    return joined.select(
        sf.col("datasetA.job_id").alias("job_id"),
        sf.col("datasetB.candidate_id").alias("candidate_id"),
    ).distinct()


LSH = Matcher(
    name="lsh",
    components=("semantic", "skill", "experience"),
    uses_job_sample=False,
    generate_pairs=lsh_pairs,
)
