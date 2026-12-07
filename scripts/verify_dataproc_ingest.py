"""Check read-only Iceberg results for the initial, delta, or retry smoke phase."""

import argparse

from common.config import load_config, table_name
from common.spark import create_spark
from common.tables import read_table

PHASES = ("initial", "delta", "retry")
SOURCES = (("candidates", "candidate_id", 2), ("jobs", "job_id", 1))


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def snapshot_ids(spark, config, logical):
    return [
        row.snapshot_id
        for row in spark.table(f"{table_name(config, logical)}.snapshots")
        .orderBy("committed_at")
        .select("snapshot_id")
        .collect()
    ]


def check_raw(spark, config, phase, run_prefix):
    latest = {}
    for entity, key, count in SOURCES:
        logical = f"lake.{entity}"
        rows = read_table(spark, config, logical).orderBy(key).collect()
        expected_ids = [f"{key.removesuffix('_id')}_{index:03d}" for index in range(1, count + 1)]
        require([row[key] for row in rows] == expected_ids, f"Unexpected {logical} IDs")
        changed = phase != "initial"
        expected_runs = [f"{run_prefix}-initial"] * count
        if changed:
            expected_runs[0] = f"{run_prefix}-delta"
        require(
            [row.run_id for row in rows] == expected_runs, f"Unexpected {logical} write lineage"
        )
        expected_deleted = [entity == "jobs" and changed, *([False] * (count - 1))]
        require(
            [row.is_deleted for row in rows] == expected_deleted,
            f"Unexpected {logical} soft-deleted rows",
        )
        if entity == "candidates":
            title = "Dataproc smoke updated" if changed else "Synthetic profile 1"
            require(rows[0].title == title, "Candidate title does not match the smoke phase")
        history = snapshot_ids(spark, config, logical)
        require(len(history) == (2 if changed else 1), f"Unexpected {logical} snapshot count")
        if changed:
            before = (
                read_table(spark, config, logical, snapshot_id=history[0]).orderBy(key).collect()
            )
            require(before[1:] == rows[1:], f"Unchanged {logical} rows were modified")
            require(
                before[0].updated_at < rows[0].updated_at and not before[0].is_deleted,
                f"Unexpected {logical} first snapshot",
            )
        latest[f"app.{entity}"] = max(row.updated_at for row in rows)
        print(f"{logical}: {len(rows)} rows, snapshots {history}")
    return latest


def check_watermarks(spark, config, latest, phase):
    logical = "lake.ingestion_state"
    history = snapshot_ids(spark, config, logical)
    require(len(history) == 2 * (PHASES.index(phase) + 1), "Unexpected state snapshot count")
    prior = {}
    for snapshot in history[1::2]:
        rows = read_table(spark, config, logical, snapshot_id=snapshot).collect()
        current = {row.table_name: row.watermark for row in rows}
        require(
            len(rows) == 2 and current.keys() == latest.keys(), "Expected one state row per source"
        )
        require(len(set(current.values())) == 1, "The source bounds differ within one attempt")
        if prior:
            require(
                all(current[name] > prior[name] for name in latest), "Watermark failed to advance"
            )
        prior = current
        print(f"Watermarks at state snapshot {snapshot}: {current}")
    require(all(prior[name] >= latest[name] for name in latest), "Watermark trails an ingested row")


def check_manifest(spark, config, phase, run_prefix):
    rows = read_table(spark, config, "lake.run_manifest").orderBy("started_at").collect()
    expected = [
        (f"{run_prefix}-initial", sum(count for _, _, count in SOURCES)),
        (f"{run_prefix}-delta", 2),
        (f"{run_prefix}-delta", 0),
    ][: PHASES.index(phase) + 1]
    require(
        [(row.run_id, row.rows_out) for row in rows] == expected,
        "Unexpected manifest run IDs or write counts",
    )
    require(len({row.started_at for row in rows}) == len(rows), "Repeated attempt start time")
    for row in rows:
        require(
            row.stage == "ingest"
            and row.status == "SUCCEEDED"
            and row.matcher is None
            and row.input_snapshot_id is None
            and row.rows_in >= row.rows_out
            and row.finished_at >= row.started_at,
            "Unexpected ingestion manifest event",
        )
        print(f"{row.run_id} {row.status} rows_in={row.rows_in} rows_out={row.rows_out}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True)
    parser.add_argument("--phase", required=True, choices=PHASES)
    parser.add_argument("--run-prefix", required=True)
    args = parser.parse_args()
    config = load_config(args.config, lake_only=True)
    spark = create_spark(config, "PrismaLake Dataproc ingestion verification")
    try:
        latest = check_raw(spark, config, args.phase, args.run_prefix)
        check_watermarks(spark, config, latest, args.phase)
        check_manifest(spark, config, args.phase, args.run_prefix)
        print(f"PASS {args.phase}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
