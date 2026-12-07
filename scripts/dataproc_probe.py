"""Read-only PostgreSQL, lake, Spark worker, and Python checks."""

import argparse
import json
from datetime import UTC, datetime

from pyspark.sql import functions

from common.config import load_config, table_name
from common.jdbc import jdbc_options
from common.spark import EXECUTOR_MEASUREMENT, create_spark, observed_executors
from common.tables import current_snapshot_id, read_table


def jdbc_probe(spark, config, role):
    options = jdbc_options(config, role)
    url = options.pop("url")
    table = (
        "(SELECT i, current_user::text AS db_role, inet_client_addr()::text AS client_addr, "
        "(SELECT ssl FROM pg_catalog.pg_stat_ssl WHERE pid=pg_backend_pid()) AS tls "
        "FROM generate_series(0,3) AS p(i)) AS prismalake_probe"
    )
    frame = spark.read.jdbc(
        url, table, predicates=[f"i = {index}" for index in range(4)], properties=options
    )
    rows = [
        row.asDict()
        for row in frame.withColumn("task_partition", functions.spark_partition_id()).collect()
    ]
    if {row["i"] for row in rows} != set(range(4)) or any(row["tls"] is not True for row in rows):
        raise RuntimeError("Expected four PostgreSQL JDBC probe rows with TLS")
    return rows


def python_worker(batches):
    import os
    import platform
    import socket

    import onnxruntime
    import pandas as pd
    import pyarrow

    from common.contracts import schema
    from stages.features.embedding import load_encoder, model_revision

    # Verify that the unpacked application archive exposes packaged schema data.
    schema("lake.candidate_features")
    model_path = (
        os.environ.get("PRISMALAKE_EXECUTOR_MODEL_PATH") or os.environ["PRISMALAKE_MODEL_PATH"]
    )
    model = load_encoder(model_path)
    [embedding] = model.encode(["PrismaLake deployment probe"])
    if len(embedding) != 384 or not 0.999 <= float(embedding @ embedding) <= 1.001:
        raise RuntimeError("The worker model did not produce a normalized 384-vector")
    for batch in batches:
        if batch.empty:
            continue
        yield pd.DataFrame(
            [
                {
                    "host": socket.gethostname(),
                    "python_version": platform.python_version(),
                    "architecture": platform.machine(),
                    "arrow_version": pyarrow.__version__,
                    "onnxruntime_version": onnxruntime.__version__,
                    "model_revision": model_revision(model_path),
                    "rows": len(batch),
                }
            ]
        )


def python_probe(spark):
    frame = spark.range(4, numPartitions=2).mapInPandas(
        python_worker,
        "host string, python_version string, architecture string, arrow_version string, "
        "onnxruntime_version string, model_revision string, rows long",
    )
    rows = [row.asDict() for row in frame.collect()]
    if sum(row["rows"] for row in rows) != 4 or any(
        not row["python_version"].startswith("3.11.") for row in rows
    ):
        raise RuntimeError("Expected all probe input rows on Python 3.11 workers")
    return rows


def executor_probe(spark, config):
    context = spark.sparkContext
    requested = int(config["spark"]["num_executors"])
    partitions = max(context.defaultParallelism, requested)
    started = datetime.now(UTC)
    spark.range(partitions * 4, numPartitions=partitions).count()
    observed = observed_executors(spark, started, datetime.now(UTC))
    return {
        "application_id": context.applicationId,
        "master": context.master,
        "requested_executors": requested,
        "observed_executors": observed,
        "measurement": EXECUTOR_MEASUREMENT,
    }


def inspect_lake(spark, config):
    utc_format = "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"
    tables = {}
    for logical in ("lake.candidates", "lake.jobs"):
        name = table_name(config, logical)
        snapshot_id = current_snapshot_id(spark, config, logical)
        snapshot = (
            spark.table(f"{name}.snapshots")
            .where(functions.col("snapshot_id") == snapshot_id)
            .first()
        )
        tables[logical] = {
            "snapshot_id": snapshot_id,
            "rows": int(snapshot.summary["total-records"]) if snapshot else 0,
        }
    return {
        "raw": tables,
        "watermarks": [
            row.asDict()
            for row in read_table(spark, config, "lake.ingestion_state")
            .withColumn("watermark", functions.date_format("watermark", utc_format))
            .collect()
        ],
        "ingestion_attempts": [
            row.asDict()
            for row in read_table(spark, config, "lake.run_manifest")
            .where("stage = 'ingest'")
            .orderBy(functions.col("started_at").desc())
            .limit(10)
            .withColumns(
                {
                    name: functions.date_format(name, utc_format)
                    for name in ("started_at", "finished_at")
                }
            )
            .collect()
        ],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True)
    parser.add_argument("--check", required=True, choices=("jdbc", "python", "executors", "lake"))
    parser.add_argument("--role", choices=("source", "serving"), default="source")
    args = parser.parse_args()
    config = load_config(args.config, lake_only=args.check != "jdbc")
    fixed = config["spark"]["fixed_executors"]
    if args.check == "executors" and fixed:
        config["spark"]["conf"].setdefault("spark.scheduler.minRegisteredResourcesRatio", "1.0")
    spark = create_spark(config, f"PrismaLake Dataproc {args.check} probe")
    try:
        if (
            args.check in ("jdbc", "python")
            or (args.check == "executors" and config["environment"] == "dataproc")
        ) and spark.sparkContext.master != "yarn":
            raise RuntimeError("This probe requires YARN executors")
        if args.check == "jdbc":
            result = jdbc_probe(spark, config, args.role)
        elif args.check == "python":
            result = python_probe(spark)
        elif args.check == "executors":
            result = executor_probe(spark, config)
        else:
            result = inspect_lake(spark, config)
        print(json.dumps(result, indent=2, default=str))
        if args.check == "executors" and (
            result["observed_executors"] == 0
            or (fixed and result["observed_executors"] != result["requested_executors"])
        ):
            raise RuntimeError("Observed executor count did not meet the probe requirements")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
