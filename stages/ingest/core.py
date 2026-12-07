"""Incremental source windows, current-state merges, and watermark commits."""

from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from functools import reduce
from operator import and_
from uuid import uuid4

from pyspark import StorageLevel
from pyspark.sql import functions

from common.config import table_name
from common.contracts import schema, spark_schema
from common.jdbc import connect
from common.run_logging import log_run
from common.tables import initialize_lake, read_table
from common.watermarks import replay_window

STATE = "lake.ingestion_state"


def source_time(connection):
    return connection.execute("SELECT clock_timestamp()").fetchone()[0]


@contextmanager
def serialized_ingestion(config):
    # Session locks survive statement commits and are released when the connection closes.
    lock_key = f"{config['catalog']['warehouse'].rstrip('/')}:{table_name(config, STATE)}"
    with connect(config, autocommit=True) as connection:
        acquired = connection.execute(
            "SELECT pg_try_advisory_lock(hashtextextended(%s, 0))", (lock_key,)
        ).fetchone()[0]
        if not acquired:
            raise RuntimeError("Another ingestion writer holds the warehouse lock")
        yield connection


def read_watermark(spark, config, source):
    rows = (
        read_table(spark, config, STATE)
        .where(functions.col("table_name") == source)
        .select(functions.unix_micros("watermark").alias("micros"))
        .take(2)
    )
    if len(rows) > 1:
        raise ValueError(f"Duplicate watermark rows for {source}")
    if rows:
        return datetime(1970, 1, 1, tzinfo=UTC) + timedelta(microseconds=rows[0].micros)
    return None


def source_window(frame, watermark, upper, lookback_seconds):
    updated = functions.col("updated_at")
    if watermark is None:
        return frame.where(updated <= functions.lit(upper))
    lower, upper = replay_window(watermark, upper, lookback_seconds)
    return frame.where(updated.between(functions.lit(lower), functions.lit(upper)))


def compare_raw(batch, target, source_columns, key, rows_in):
    """Count eligible writes and detect incompatible versions before any raw commit."""
    incoming, current = batch.alias("s"), target.alias("t")
    source_time_col, target_time_col = functions.col("s.updated_at"), functions.col("t.updated_at")
    same_payload = reduce(
        and_,
        (
            functions.col(f"s.{name}").eqNullSafe(functions.col(f"t.{name}"))
            for name in source_columns
        ),
    )
    existing_id = functions.col(f"t.{key}")
    stats = (
        incoming.join(current, functions.col(f"s.{key}") == existing_id, "left")
        .agg(
            functions.count("*").alias("joined"),
            functions.count_if(existing_id.isNull() | (source_time_col > target_time_col)).alias(
                "changed"
            ),
            functions.count_if((source_time_col == target_time_col) & ~same_payload).alias(
                "conflicts"
            ),
        )
        .first()
    )
    if stats.joined != rows_in:
        raise ValueError(f"Duplicate raw rows found for an incoming {key}")
    if stats.conflicts:
        raise ValueError(f"Conflicting payload at equal updated_at for {key}")
    return stats.changed


def merge_rows(spark, frame, target, key, matched_condition):
    view = f"ingest_{uuid4().hex}"
    frame.createTempView(view)
    try:
        spark.sql(
            f"""
            MERGE INTO {target} AS t USING {view} AS s ON t.{key} = s.{key}
            WHEN MATCHED AND {matched_condition} THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        )
    finally:
        spark.catalog.dropTempView(view)


def advance_watermark(spark, config, source, upper):
    state = spark.createDataFrame([(source, upper)], spark_schema(STATE))
    merge_rows(spark, state, table_name(config, STATE), "table_name", "s.watermark > t.watermark")


def ingest_source(spark, config, connection, source, target, run_id, started, upper, metrics):
    contract = schema(source)
    columns = list(contract["properties"])
    (key,) = contract["x-primary-key"]
    watermark = read_watermark(spark, config, source)
    jdbc_frame = read_table(spark, config, source, jdbc_partition_column=key).select(*columns)
    batch = source_window(
        jdbc_frame, watermark, upper, int(config["ingestion"]["lookback_seconds"])
    ).persist(StorageLevel.MEMORY_AND_DISK)
    try:
        rows_in = batch.count()
        metrics.rows_in += rows_in
        if rows_in:
            changed = compare_raw(batch, read_table(spark, config, target), columns, key, rows_in)
            if changed:
                raw = batch.withColumn("ingested_at", functions.lit(started)).withColumn(
                    "run_id", functions.lit(run_id)
                )
                connection.execute("SELECT 1")  # Verify the lock session before the commit.
                merge_rows(
                    spark, raw, table_name(config, target), key, "s.updated_at > t.updated_at"
                )
                metrics.rows_out += changed
        if watermark != upper:
            connection.execute("SELECT 1")
            advance_watermark(spark, config, source, upper)
    finally:
        batch.unpersist()


def ingest(spark, config, run_id):
    with serialized_ingestion(config) as connection:
        initialize_lake(spark, config)
        with log_run(spark, config, run_id, "ingest") as metrics:
            started = source_time(connection)
            upper = started - timedelta(seconds=int(config["ingestion"]["safety_lag_seconds"]))
            for entity in ("candidates", "jobs"):
                ingest_source(
                    spark,
                    config,
                    connection,
                    f"app.{entity}",
                    f"lake.{entity}",
                    run_id,
                    started,
                    upper,
                    metrics,
                )
