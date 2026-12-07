"""Features stage: raw lake candidates/jobs -> feature tables for one run.

    spark-submit stages/features/run.py --config conf/<env>.yaml --run-id <id>

Recomputes features for every non-deleted raw entity and replaces this run's
rows in one commit per table, so a retry under the same run ID never duplicates.
"""

from __future__ import annotations

import os

from pyspark.sql import functions as sf

from common.cli import stage_argument_parser
from common.config import load_config
from common.contracts import spark_schema
from common.run_inputs import (
    FEATURE_OUTPUTS,
    features_completed,
    pin_snapshot,
    pinned_snapshot,
    run_manifest,
)
from common.run_logging import log_run
from common.spark import create_spark
from common.tables import merge_run_rows, read_table
from stages.features.core import TEXT_COLUMNS, build_feature_batch, model_version
from stages.features.embedding import load_encoder, model_revision

OUTPUTS = FEATURE_OUTPUTS


def read_live_entities(spark, config, entity: str, snapshot_id):
    """Non-deleted raw rows renamed to the generic (id, title, body, skills_field)."""
    id_col, title_col, body_col, skills_col = TEXT_COLUMNS[entity]
    raw = read_table(spark, config, f"lake.{entity}", snapshot_id=snapshot_id)
    return raw.where(~sf.col("is_deleted")).select(
        sf.col(id_col).alias("id"),
        sf.col(title_col).alias("title"),
        sf.col(body_col).alias("body"),
        sf.col(skills_col).alias("skills_field"),
    )


def compute_features(
    entities, model_dir: str, run_id: str, version: str, output: str, *, expected_revision=None
):
    """Distributed extraction + embedding; the model loads once per Python worker."""

    def per_partition(batches):
        worker_dir = os.environ.get("PRISMALAKE_EXECUTOR_MODEL_PATH") or model_dir
        encoder = load_encoder(worker_dir)
        if expected_revision and model_revision(worker_dir) != expected_revision:
            raise ValueError("Worker MiniLM revision differs from the driver revision")
        for batch in batches:
            yield build_feature_batch(batch, encoder.encode, run_id, version)

    return entities.mapInPandas(per_partition, schema=spark_schema(output))


def write_features(spark, config, run_id, entity, snapshot, model_dir, revision):
    entities = read_live_entities(spark, config, entity, snapshot)
    output = OUTPUTS[entity]
    committed = pinned_snapshot(spark, config, output, run_id)
    version = model_version(config["features"]["model_name"], revision)
    if committed is None:
        features = compute_features(
            entities, model_dir, run_id, version, output, expected_revision=revision
        )
        merge_run_rows(spark, config, output, features, run_id)
    rows_in = entities.count()
    written = read_table(spark, config, output, snapshot_id=committed).where(
        sf.col("run_id") == run_id
    )
    if committed is not None and written.where(sf.col("model_version") != version).take(1):
        raise ValueError(f"{output}: retry requires the original feature model revision")
    rows_out = written.count()
    if rows_in != rows_out:
        raise RuntimeError(f"{output}: wrote {rows_out} rows for {rows_in} live entities")
    if committed is None:
        pin_snapshot(spark, config, output, run_id)
    return rows_in, rows_out


def run_features(spark, config, run_id):
    if features_completed(run_manifest(spark, config, run_id)):
        return
    model_dir = config["features"]["model_path"]
    if not model_dir:
        raise ValueError("features.model_path is empty; set PRISMALAKE_MODEL_PATH")
    revision = model_revision(model_dir)
    snapshots = {
        entity: pin_snapshot(spark, config, f"lake.{entity}", run_id, use_configured=True)
        for entity in OUTPUTS
    }
    with log_run(
        spark, config, run_id, "features", input_snapshot_id=snapshots["candidates"]
    ) as metrics:
        for entity in OUTPUTS:
            rows_in, rows_out = write_features(
                spark, config, run_id, entity, snapshots[entity], model_dir, revision
            )
            metrics.rows_in += rows_in
            metrics.rows_out += rows_out


def main() -> None:
    args = stage_argument_parser(__doc__).parse_args()
    config = load_config(args.config, lake_only=True)
    spark = create_spark(config, f"PrismaLake features {args.run_id}")
    try:
        run_features(spark, config, args.run_id)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
