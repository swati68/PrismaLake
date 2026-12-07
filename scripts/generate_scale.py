"""Copy or scale pinned Iceberg raw tables into a separate HadoopCatalog warehouse."""

import argparse
import json

from pyspark.sql import functions

from common.config import load_config, table_name, validate_scale_warehouses
from common.contracts import schema, spark_schema
from common.spark import catalog_settings, create_spark
from common.tables import current_snapshot_id, initialize_lake, read_table

RAW_TABLES = ("lake.candidates", "lake.jobs")


def scale_rows(frame, key, logical, factor, run_id):
    if factor == 1:
        return frame
    replica = functions.explode(functions.sequence(functions.lit(1), functions.lit(factor)))
    expanded = frame.withColumn("_scale_replica", replica)
    return (
        expanded.withColumn(
            key,
            functions.concat(
                functions.lit(f"scale-{factor}x:{logical.split('.')[1]}:"),
                functions.col("_scale_replica").cast("string"),
                functions.lit(":"),
                functions.col(key),
            ),
        )
        .withColumn("run_id", functions.lit(run_id))
        .drop("_scale_replica")
    )


def source_catalog(spark, config):
    scale = config["scale"]
    warehouse = scale.get("source_warehouse")
    if not warehouse:
        raise ValueError("Scale generation requires a derived profile with a source warehouse")
    target = config["catalog"]
    validate_scale_warehouses(
        warehouse,
        target["warehouse"],
        config["environment"],
        siblings=(
            uri
            for factor, uri in scale.get("warehouses", {}).items()
            if factor != f"{scale['factor']}x" and uri
        ),
    )
    if any(spark.conf.get(key) != value for key, value in catalog_settings(target).items()):
        raise ValueError("Effective Spark catalog does not match the configured scale destination")
    source = {**target, "name": f"{target['name']}_scale_input", "warehouse": warehouse}
    for key, value in catalog_settings(source).items():
        spark.conf.set(key, value)
    return {**config, "catalog": source}


def snapshot_summary(spark, config, logical, snapshot_id):
    return (
        spark.table(f"{table_name(config, logical)}.snapshots")
        .where(functions.col("snapshot_id") == snapshot_id)
        .select("summary")
        .first()
        .summary
    )


def prepared_source(spark, source, logical, pinned):
    snapshot_id = pinned.get(logical) or current_snapshot_id(spark, source, logical)
    if snapshot_id is None:
        raise ValueError(f"{logical} has no baseline snapshot")
    frame = read_table(spark, source, logical, snapshot_id=snapshot_id)
    if frame.schema != spark_schema(logical):
        raise ValueError(f"{logical} baseline does not match the frozen raw schema")
    (key,) = schema(logical)["x-primary-key"]
    counts = frame.agg(
        functions.count("*").alias("rows"),
        functions.countDistinct(key).alias("unique_ids"),
        functions.min(functions.length(functions.trim(functions.col(key)))).alias("shortest_id"),
    ).first()
    if not counts.rows or counts.rows != counts.unique_ids or not counts.shortest_id:
        raise ValueError(f"{logical} baseline needs nonempty, distinct source IDs")
    return frame, key, snapshot_id, counts.rows


def generate(spark, config, run_id):
    if not run_id.strip():
        raise ValueError("Scale run ID must be nonempty")
    source = source_catalog(spark, config)
    factor = config["scale"]["factor"]
    configured = config["inputs"]["snapshots"]
    pinned = {logical: configured[logical] for logical in RAW_TABLES if logical in configured}
    if pinned and (
        set(pinned) != set(RAW_TABLES)
        or any(type(value) is not int or value <= 0 for value in pinned.values())
    ):
        raise ValueError("Pin both raw source snapshots as positive integers")

    # Resolve and validate both input snapshots before initializing the destination.
    inputs = {logical: prepared_source(spark, source, logical, pinned) for logical in RAW_TABLES}
    initialize_lake(spark, config)
    plans = {}
    for logical, (frame, key, input_id, rows) in inputs.items():
        target = table_name(config, logical)
        properties = {
            "prismalake.scale.factor": str(factor),
            "prismalake.scale.run-id": run_id,
            "prismalake.scale.source-warehouse": source["catalog"]["warehouse"],
            "prismalake.scale.source-table": source["tables"][logical],
            "prismalake.scale.source-snapshot-id": str(input_id),
        }
        existing = current_snapshot_id(spark, config, logical)
        if existing is not None:
            summary = snapshot_summary(spark, config, logical, existing)
            if (
                any(summary.get(name) != value for name, value in properties.items())
                or int(summary.get("total-records", -1)) != rows * factor
            ):
                raise ValueError(
                    f"{logical} destination already has different data; use a fresh warehouse"
                )
        plans[logical] = (frame, key, input_id, rows, target, properties, existing)

    result = {}
    for logical, (frame, key, input_id, rows, target, properties, existing) in plans.items():
        snapshot_id = existing
        if snapshot_id is None:
            writer = scale_rows(frame, key, logical, factor, run_id).writeTo(target)
            for name, value in properties.items():
                writer = writer.option(f"snapshot-property.{name}", value)
            writer.append()
            snapshot_id = current_snapshot_id(spark, config, logical)
            summary = snapshot_summary(spark, config, logical, snapshot_id)
            if int(summary.get("total-records", -1)) != rows * factor:
                raise RuntimeError(f"{logical} committed an unexpected row count")
        result[logical] = {
            "input_snapshot_id": input_id,
            "output_snapshot_id": snapshot_id,
            "input_rows": rows,
            "output_rows": rows * factor,
            "reused": existing is not None,
        }
    return {"factor": factor, "run_id": run_id, "tables": result}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True)
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args()
    config = load_config(args.config, lake_only=True)
    spark = create_spark(config, "PrismaLake Iceberg scale generator")
    try:
        print(json.dumps(generate(spark, config, args.run_id), indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
