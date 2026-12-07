"""Durable per-run snapshot pins and completion checks using the existing lake."""

from hashlib import sha256

from common.config import table_name
from common.tables import append_rows, current_snapshot_id, read_table, snapshot_reference

FEATURE_OUTPUTS = {"candidates": "lake.candidate_features", "jobs": "lake.job_features"}


def run_tag(run_id):
    return "run_" + sha256(run_id.encode()).hexdigest()


def pinned_snapshot(spark, config, logical, run_id):
    return snapshot_reference(spark, config, logical, run_tag(run_id))


def pin_snapshot(spark, config, logical, run_id, *, use_configured=False):
    """Keep the first selected snapshot across separate applications and retries."""
    tag = run_tag(run_id)
    configured = config["inputs"]["snapshots"].get(logical) if use_configured else None
    existing = snapshot_reference(spark, config, logical, tag)
    if existing is None:
        snapshot = (
            configured if configured is not None else current_snapshot_id(spark, config, logical)
        )
        if snapshot is None:
            # Represent an empty input with a real snapshot too. Append no rows.
            append_rows(read_table(spark, config, logical).limit(0), config, logical)
            snapshot = current_snapshot_id(spark, config, logical)
        name = table_name(config, logical)
        spark.sql(
            f"ALTER TABLE {name} CREATE TAG IF NOT EXISTS {tag} AS OF VERSION {int(snapshot)}"
        )
        existing = snapshot_reference(spark, config, logical, tag)
    if configured is not None and existing != configured:
        raise ValueError(f"Configured snapshot for {logical} conflicts with the pin for {run_id}")
    return existing


def successful_matchers(manifest):
    rows = (
        manifest.where("stage = 'match' AND status = 'SUCCEEDED'")
        .select("matcher")
        .distinct()
        .collect()
    )
    return {row.matcher for row in rows}


def features_completed(manifest):
    return bool(manifest.where("stage = 'features' AND status = 'SUCCEEDED'").take(1))


def run_manifest(spark, config, run_id):
    from pyspark.sql.functions import col

    return read_table(spark, config, "lake.run_manifest").where(col("run_id") == run_id)
