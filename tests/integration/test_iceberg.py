import sys
from uuid import uuid4

import pytest

from common.config import table_name
from common.contracts import spark_schema
from common.run_logging import log_run
from common.tables import current_snapshot_id, read_table, replace_fixture_table
from scripts.load_fixtures import seed_lake

pytestmark = pytest.mark.integration


def test_spark_initialization_jdbc_and_distributed_arrow(spark, config, loaded_fixtures):
    assert spark.version == "3.5.3"
    jvm = spark.sparkContext._jvm
    assert jvm.scala.util.Properties.versionNumberString() == "2.12.18"
    assert jvm.java.lang.System.getProperty("java.specification.version") == "11"
    assert sys.version_info[:3] == (3, 11, 14)
    assert spark.conf.get("spark.sql.session.timeZone") == "UTC"
    assert read_table(spark, config, "app.candidates").count() == 200
    assert read_table(spark, config, "prismalake.matches").count() >= 225

    def echo_batches(batches):
        assert sys.version_info[:3] == (3, 11, 14)
        yield from batches

    assert spark.range(10).mapInPandas(echo_batches, "id long").count() == 10


def test_iceberg_create_write_read_merge_and_snapshot(spark, config):
    name = f"{config['catalog']['name']}.{config['catalog']['namespace']}.smoke_{uuid4().hex}"
    try:
        spark.sql(
            f"CREATE TABLE {name} (id BIGINT NOT NULL, value STRING) USING iceberg TBLPROPERTIES ('format-version'='2')"
        )
        spark.sql(f"INSERT INTO {name} VALUES (1, 'before')")  # noqa: S608 - generated table name
        before = spark.sql(f"SELECT snapshot_id FROM {name}.snapshots").first()[0]  # noqa: S608 - generated table name
        spark.sql(
            f"MERGE INTO {name} t USING (SELECT 1L AS id, 'after' AS value) s ON t.id=s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
        )
        assert spark.table(name).first()["value"] == "after"
        assert (
            spark.read.option("snapshot-id", str(before))
            .format("iceberg")
            .load(name)
            .first()["value"]
            == "before"
        )
        probe = {**config, "tables": {**config["tables"], "lake.smoke": name.split(".", 1)[1]}}
        assert current_snapshot_id(spark, probe, "lake.smoke") != before
        spark.sql(
            f"CALL {config['catalog']['name']}.system.rollback_to_snapshot(table => '{name.split('.', 1)[1]}', snapshot_id => {before})"
        )
        assert current_snapshot_id(spark, probe, "lake.smoke") == before
        assert spark.table(name).first()["value"] == "before"
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name} PURGE")


def test_all_lake_table_columns_and_fixture_counts(spark, config, loaded_fixtures):
    for logical, rows in loaded_fixtures.items():
        if not logical.startswith("lake."):
            continue
        frame = read_table(spark, config, logical)
        assert frame.schema == spark_schema(logical)
        if logical != "lake.run_manifest":
            assert frame.count() == len(rows)
    for logical, fields in [
        ("lake.candidates", ["category"]),
        ("lake.jobs", ["category"]),
        ("lake.matches", ["run_id", "matcher"]),
    ]:
        partitions = spark.table(f"{table_name(config, logical)}.partitions")
        assert partitions.schema["partition"].dataType.fieldNames() == fields


def test_local_fixture_lake_replacement_is_idempotent(spark, config, loaded_fixtures):
    before = {
        table: read_table(spark, config, table).count()
        for table in ("lake.candidates", "lake.matches")
    }
    seed_lake(spark, config, loaded_fixtures)
    assert before == {table: read_table(spark, config, table).count() for table in before}
    with pytest.raises(ValueError, match="Append-only"):
        replace_fixture_table(
            spark.table(table_name(config, "lake.run_manifest")), config, "lake.run_manifest"
        )


def test_matching_can_join_metadata_without_stage_imports(spark, config, loaded_fixtures):
    candidates = read_table(spark, config, "lake.candidates")
    features = read_table(spark, config, "lake.candidate_features").where("run_id='fixture-v1'")
    joined = features.join(candidates, features.id == candidates.candidate_id)
    assert joined.where("is_deleted = false").count() == 190
    assert "experience_years" in joined.columns
    jobs = read_table(spark, config, "lake.jobs")
    assert "experience_required" in jobs.columns and "is_deleted" in jobs.columns


def test_append_only_manifest_records_success_failure_and_retry(spark, config, loaded_fixtures):
    run = "integration-" + uuid4().hex
    snapshot = current_snapshot_id(spark, config, "lake.candidates")
    with log_run(spark, config, run, "ingest", input_snapshot_id=snapshot) as metrics:
        metrics.rows_in = 200
        metrics.rows_out = 200
    with pytest.raises(RuntimeError, match="deliberate"):
        with log_run(spark, config, run, "ingest", input_snapshot_id=snapshot):
            raise RuntimeError("deliberate test failure")
    with log_run(spark, config, run, "match", matcher="lsh"):
        pass
    rows = read_table(spark, config, "lake.run_manifest").where(f"run_id='{run}'").collect()
    assert len(rows) == 3
    assert {row.num_executors for row in rows} == {1}
    assert {(row.stage, row.matcher, row.status) for row in rows} == {
        ("ingest", None, "SUCCEEDED"),
        ("ingest", None, "FAILED"),
        ("match", "lsh", "SUCCEEDED"),
    }
    assert len({row.started_at for row in rows}) == 3


def test_parallel_jdbc_read_preserves_all_ids(spark, config, loaded_fixtures):
    source = config["postgres"]["source"]
    parallel_config = {
        **config,
        "postgres": {
            **config["postgres"],
            "source": {**source, "jdbc": {"num_partitions": 4, "fetchsize": 32}},
        },
    }
    default = read_table(spark, config, "app.candidates")
    parallel = read_table(
        spark, parallel_config, "app.candidates", jdbc_partition_column="candidate_id"
    )
    assert default.rdd.getNumPartitions() == 1
    assert parallel.rdd.getNumPartitions() == 4
    assert sorted(row.candidate_id for row in parallel.collect()) == sorted(
        row["candidate_id"] for row in loaded_fixtures["app.candidates"]
    )
