"""Analysis test fixtures: a local Spark session and small contract-shaped DataFrames."""

import pytest

from common.config import ROOT, load_config
from common.contracts import spark_rows, spark_schema
from common.spark import create_spark
from common.tables import initialize_lake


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
    }

    def build(table: str, rows: list[dict]):
        full_rows = [{**defaults[table], **row} for row in rows]
        return spark.createDataFrame(spark_rows(table, full_rows), spark_schema(table))

    return build
