"""Features stage: raw lake candidates/jobs -> feature tables for one run.

    spark-submit stages/features/run.py --config conf/<env>.yaml --run-id <id>

Recomputes features for every non-deleted raw entity and replaces this run's
rows in one commit per table, so a retry under the same run ID never duplicates.
"""

from __future__ import annotations

from pyspark.sql import functions as sf

from common.cli import stage_argument_parser
from common.config import load_config
from common.contracts import spark_schema
from common.run_logging import log_run
from common.spark import create_spark
from common.tables import current_snapshot_id, read_table, replace_rows
from stages.features.core import TEXT_COLUMNS, build_feature_batch, model_version
from stages.features.embedding import load_encoder, model_revision

OUTPUTS = {"candidates": "lake.candidate_features", "jobs": "lake.job_features"}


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


def compute_features(entities, model_dir: str, run_id: str, version: str, output: str):
    """Distributed extraction + embedding; the model loads once per Python worker."""

    def per_partition(batches):
        encoder = load_encoder(model_dir)
        for batch in batches:
            yield build_feature_batch(batch, encoder.encode, run_id, version)

    return entities.mapInPandas(per_partition, schema=spark_schema(output))


def main() -> None:
    args = stage_argument_parser(__doc__).parse_args()
    config = load_config(args.config)
    model_dir = config["features"].get("model_path")
    if not model_dir:
        raise SystemExit("features.model_path is empty; set PRISMALAKE_MODEL_PATH")
    version = model_version(config["features"]["model_name"], model_revision(model_dir))
    spark = create_spark(config, f"PrismaLake features {args.run_id}")
    try:
        snapshots = {
            entity: current_snapshot_id(spark, config, f"lake.{entity}") for entity in OUTPUTS
        }
        with log_run(
            spark,
            config,
            args.run_id,
            "features",
            input_snapshot_id=snapshots["candidates"],
        ) as metrics:
            for entity, output in OUTPUTS.items():
                entities = read_live_entities(spark, config, entity, snapshots[entity])
                features = compute_features(entities, model_dir, args.run_id, version, output)
                replace_rows(features, config, output, {"run_id": args.run_id})
                written = read_table(spark, config, output).where(sf.col("run_id") == args.run_id)
                metrics.rows_in += entities.count()
                metrics.rows_out += written.count()
            if metrics.rows_out != metrics.rows_in:
                raise RuntimeError(
                    f"Wrote {metrics.rows_out} feature rows for {metrics.rows_in} live entities"
                )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
