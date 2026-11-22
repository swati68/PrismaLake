import json

import pytest
from jsonschema import Draft202012Validator, ValidationError

from common.config import ROOT
from common.contracts import SCHEMAS, schema, validate_row, validate_rows
from scripts.generate_fixtures import generated_files
from scripts.render_contracts import render
from scripts.validate_fixtures import validate_fixtures


def test_official_schema_files_and_generated_sql_are_consistent():
    for path in SCHEMAS.glob("*.json"):
        definition = json.loads(path.read_text())
        Draft202012Validator.check_schema(definition)
        assert set(definition["properties"]) == set(definition["required"])
        assert set(definition["x-primary-key"]) <= set(definition["properties"])
    for filename, content in render().items():
        assert (ROOT / "contracts" / filename).read_text() == content
    assert len(list(SCHEMAS.glob("*.json"))) == 11


def test_deterministic_fixture_contents_and_cross_table_relations():
    for filename, content in generated_files().items():
        assert (ROOT / "data/fixtures" / filename).read_text() == content
    data = validate_fixtures()
    assert len(data["app.candidates"]) == 200
    assert len(data["app.jobs"]) == 50
    assert any(row["is_deleted"] for row in data["app.candidates"])
    assert any(row["experience_score"] is None for row in data["lake.matches"])


@pytest.mark.parametrize(
    "mutation",
    [
        {"matcher": "invented"},
        {"rank": 51},
        {"score_low": 0.99},
        {"final_score": float("nan")},
        {"computed_at": "2026-11-18T00:00:00-05:00"},
        {"unexpected": "field"},
    ],
)
def test_invalid_match_rows_are_rejected(mutation):
    from scripts.generate_fixtures import fixture_data

    row = {**fixture_data()["lake.matches"][0], **mutation}
    with pytest.raises((ValidationError, ValueError)):
        validate_row("lake.matches", row)


def test_embedding_dimension_norm_and_duplicate_keys():
    from scripts.generate_fixtures import fixture_data

    row = fixture_data()["lake.candidate_features"][0]
    with pytest.raises(ValidationError):
        validate_row("lake.candidate_features", {**row, "embedding": [1.0]})
    with pytest.raises(ValueError, match="unit L2 norm"):
        validate_row("lake.candidate_features", {**row, "embedding": [0.0] * 384})
    with pytest.raises(ValueError, match="Duplicate"):
        validate_rows("lake.candidate_features", [row, row])


def test_serving_preserves_uncertainty_and_only_accepts_lsh():
    from scripts.generate_fixtures import fixture_data

    assert set(schema("lake.matches")["properties"]) == set(
        schema("prismalake.matches")["properties"]
    )
    row = fixture_data()["prismalake.matches"][0]
    with pytest.raises(ValidationError):
        validate_row("prismalake.matches", {**row, "matcher": "keyword"})
