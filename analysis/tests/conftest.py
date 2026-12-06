"""Analysis test fixtures: a local Spark session and small contract-shaped DataFrames."""

import pytest
from psycopg import sql

from analysis.results import ANALYSIS_TABLES
from common.config import ROOT, Config, load_config, table_name
from common.contracts import spark_rows, spark_schema
from common.jdbc import connect
from common.spark import create_spark
from common.tables import initialize_lake
from scripts.load_fixtures import seed_lake, seed_postgres
from scripts.validate_fixtures import validate_fixtures


@pytest.fixture(scope="session")
def config():
    return load_config(ROOT / "conf/local.yaml")


@pytest.fixture(scope="session")
def spark(config):
    session = create_spark(config, "PrismaLake analysis tests")
    initialize_lake(session, config)
    yield session
    session.stop()


@pytest.fixture
def frame(spark):
    """Build a DataFrame for a contract table from partial rows; unset fields get defaults."""

    defaults = {
        "lake.candidates": {
            "title": None,
            "resume_text": "text",
            "skills_text": None,
            "experience_years": None,
            "category": None,
            "english_level": None,
            "updated_at": "2026-11-20T00:00:00+00:00",
            "is_deleted": False,
            "ingested_at": "2026-11-20T00:00:00+00:00",
            "run_id": "test-run",
        },
        "lake.jobs": {
            "title": "job",
            "description": "text",
            "required_skills_text": None,
            "experience_required": None,
            "category": None,
            "updated_at": "2026-11-20T00:00:00+00:00",
            "is_deleted": False,
            "ingested_at": "2026-11-20T00:00:00+00:00",
            "run_id": "test-run",
        },
        "lake.candidate_features": {
            "skills": [],
            "extraction_confidence": 0.5,
            "unmapped_text_ratio": 0.5,
            "text_length": 100,
            "embedding": [1.0] + [0.0] * 383,
            "model_version": "test-model",
            "run_id": "test-run",
        },
        "lake.matches": {
            "run_id": "test-run",
            "matcher": "lsh",
            "semantic_score": None,
            "skill_score": None,
            "experience_score": None,
            "final_score": 0.5,
            "score_low": 0.4,
            "score_high": 0.6,
            "computed_at": "2026-11-20T00:00:00+00:00",
        },
        "lake.run_manifest": {
            "run_id": "test-run",
            "matcher": None,
            "started_at": "2026-11-20T00:00:00+00:00",
            "finished_at": "2026-11-20T00:01:00+00:00",
            "input_snapshot_id": None,
            "rows_in": 0,
            "rows_out": 0,
            "num_executors": 1,
            "status": "SUCCEEDED",
        },
    }

    def build(table: str, rows: list[dict]):
        full_rows = [{**defaults[table], **row} for row in rows]
        return spark.createDataFrame(spark_rows(table, full_rows), spark_schema(table))

    return build


@pytest.fixture(scope="session")
def fixture_lake(config, spark):
    """Seed the fixture rows into PostgreSQL (with the generated DDL) and the lake."""
    data = validate_fixtures()
    seed_postgres(config, data)
    seed_lake(spark, config, data)
    return data


@pytest.fixture
def with_analysis(config):
    """Build a copy of config with some analysis settings replaced."""

    def build(**settings) -> Config:
        return Config({**config, "analysis": {**config["analysis"], **settings}})

    return build


@pytest.fixture
def clean_results(config, fixture_lake):
    """Remove the given runs' analysis rows after the test."""
    run_ids: list[str] = []
    yield run_ids
    if run_ids:
        delete_results(config, run_ids)


def delete_results(config, run_ids: list[str]) -> None:
    with connect(config, "serving") as connection:
        for logical in ANALYSIS_TABLES:
            connection.execute(
                sql.SQL("DELETE FROM {} WHERE run_id = ANY(%s)").format(
                    sql.Identifier(*table_name(config, logical).split("."))
                ),
                (run_ids,),
            )


@pytest.fixture
def count_rows(config):
    """Count one run's rows in an analysis table."""

    def count(logical: str, run_id: str) -> int:
        with connect(config, "serving") as connection:
            return connection.execute(
                sql.SQL("SELECT count(*) FROM {} WHERE run_id = %s").format(
                    sql.Identifier(*table_name(config, logical).split("."))
                ),
                (run_id,),
            ).fetchone()[0]

    return count
