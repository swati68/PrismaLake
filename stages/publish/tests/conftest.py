"""Publish test fixtures: local stack, fixture lake rows and per-test run cleanup."""

import uuid

import pytest
from psycopg import sql
from pyspark.sql import functions as sf

from common.config import ROOT, load_config, table_name
from common.contracts import spark_rows, spark_schema
from common.jdbc import connect
from common.spark import create_spark
from common.tables import append_rows, initialize_lake
from scripts.load_fixtures import seed_lake, seed_postgres
from scripts.validate_fixtures import validate_fixtures
from stages.publish.serving import staging_table_name


@pytest.fixture(scope="session")
def config():
    return load_config(ROOT / "conf/local.yaml")


@pytest.fixture(scope="session")
def spark(config):
    session = create_spark(config, "PrismaLake publish tests")
    initialize_lake(session, config)
    yield session
    session.stop()


@pytest.fixture(scope="session")
def fixture_data(config, spark):
    data = validate_fixtures()
    seed_postgres(config, data)
    seed_lake(spark, config, data)
    return data


@pytest.fixture
def new_run_id(config, spark):
    """Hand out fresh run IDs and remove their lake and serving rows afterwards.

    The fixture run is never republished: its ledger digest predates common/digest.py (#32).
    """
    created = []

    def create() -> str:
        run_id = f"test-publish-{uuid.uuid4().hex[:12]}"
        created.append(run_id)
        return run_id

    yield create
    if created:
        remove_test_runs(spark, config, created)


def remove_test_runs(spark, config, run_ids: list[str]) -> None:
    # Bootstrap is local test tooling; the ledger is append-only for the serving writer.
    with connect(config, "bootstrap") as connection:
        tables = [table_name(config, "prismalake.matches")]
        tables.append(table_name(config, "prismalake.published_runs"))
        staging = staging_table_name(config)
        if connection.execute("SELECT to_regclass(%s)", (staging,)).fetchone()[0]:
            tables.append(staging)
        for table in tables:
            connection.execute(
                sql.SQL("DELETE FROM {} WHERE run_id = ANY(%s)").format(
                    sql.Identifier(*table.split("."))
                ),
                (run_ids,),
            )
    overwrite_lake_runs(spark, config, run_ids, [])


def overwrite_lake_runs(spark, config, run_ids: list[str], rows: list[dict]) -> None:
    """Replace the runs' lake.matches rows with `rows`; no rows deletes them.

    Iceberg's overwrite-by-filter keeps the run IDs out of SQL text.
    """
    frame = spark.createDataFrame(spark_rows("lake.matches", rows), spark_schema("lake.matches"))
    frame.writeTo(table_name(config, "lake.matches")).overwrite(sf.col("run_id").isin(run_ids))


@pytest.fixture
def build_matches(fixture_data):
    """Copy the fixture's matches under another run ID, optionally for some matchers only."""

    def build(run_id: str, matchers=("lsh", "keyword", "exact")) -> list[dict]:
        return [
            {**row, "run_id": run_id}
            for row in fixture_data["lake.matches"]
            if row["matcher"] in matchers
        ]

    return build


@pytest.fixture
def write_lake_matches(spark, config):
    """Append contract-valid rows to lake.matches."""

    def write(rows: list[dict]) -> None:
        frame = spark.createDataFrame(
            spark_rows("lake.matches", rows), spark_schema("lake.matches")
        )
        append_rows(frame, config, "lake.matches")

    return write


@pytest.fixture
def replace_lake_run(spark, config):
    """Replace one run's rows in lake.matches with new contract-valid rows."""

    def replace(run_id: str, rows: list[dict]) -> None:
        overwrite_lake_runs(spark, config, [run_id], rows)

    return replace
