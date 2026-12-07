"""Feature batch assembly against the official feature contracts."""

import numpy as np
import pandas as pd
import pytest

from common.config import ROOT
from common.contracts import read_jsonl, validate_row
from stages.features.core import build_feature_batch, model_version


def fake_encode(texts):
    rng = np.random.default_rng(len(texts))
    vectors = rng.normal(size=(len(texts), 384))
    return vectors / np.linalg.norm(vectors, axis=1, keepdims=True)


def fixture_batch(entity: str) -> pd.DataFrame:
    rows = read_jsonl(ROOT / f"data/fixtures/lake_{entity}.jsonl")
    keys = {
        "candidates": ("candidate_id", "title", "resume_text", "skills_text"),
        "jobs": ("job_id", "title", "description", "required_skills_text"),
    }[entity]
    return pd.DataFrame(
        [
            {"id": r[keys[0]], "title": r[keys[1]], "body": r[keys[2]], "skills_field": r[keys[3]]}
            for r in rows
        ]
    )


@pytest.mark.parametrize(
    "entity, table", [("candidates", "lake.candidate_features"), ("jobs", "lake.job_features")]
)
def test_fixture_batches_satisfy_the_feature_contract(entity, table):
    version = model_version("sentence-transformers/all-MiniLM-L6-v2", "rev")
    result = build_feature_batch(fixture_batch(entity), fake_encode, "run-1", version)
    assert len(result) == len(fixture_batch(entity))
    for row in result.to_dict("records"):
        validate_row(table, row)
        assert row["run_id"] == "run-1"
        assert row["model_version"] == version


def test_missing_text_is_explicit():
    batch = pd.DataFrame([{"id": "c1", "title": None, "body": "", "skills_field": None}])
    row = build_feature_batch(batch, fake_encode, "r", "m@v;x").iloc[0]
    assert list(row["skills"]) == []
    assert row["text_length"] == 0
    assert row["unmapped_text_ratio"] == 0.0
    assert row["extraction_confidence"] == 0.0


def test_unexpected_columns_are_rejected():
    with pytest.raises(ValueError, match="columns"):
        build_feature_batch(pd.DataFrame({"id": ["x"]}), fake_encode, "r", "m@v;x")


def test_model_version_requires_name_and_revision():
    assert model_version("m", "abc").startswith("m@abc;")
    with pytest.raises(ValueError):
        model_version("m", "")
