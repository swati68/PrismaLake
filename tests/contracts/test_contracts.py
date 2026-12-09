import json

import pytest
import yaml
from jsonschema import Draft202012Validator, ValidationError

from common.config import ROOT
from common.contracts import SCHEMAS, schema, validate_row, validate_rows
from common.digest import compute_run_digest_from_rows
from scripts.generate_fixtures import fixture_data, generated_files
from scripts.render_contracts import render
from scripts.validate_fixtures import validate_fixtures


def test_official_schema_files_and_generated_sql_are_consistent():
    schemas = list(SCHEMAS.glob("*.schema.json"))
    tables = yaml.safe_load((ROOT / "conf/base.yaml").read_text())["tables"]
    assert {path.name for path in schemas} == {
        name.replace(".", "_") + ".schema.json"
        for name in tables
        if name != "prismalake.latest_matches"
    }
    for path in schemas:
        definition = json.loads(path.read_text())
        Draft202012Validator.check_schema(definition)
        assert set(definition["properties"]) == set(definition["required"])
        assert set(definition["x-primary-key"]) <= set(definition["properties"])
    for filename, content in render().items():
        assert (ROOT / "contracts" / filename).read_text() == content


def test_deterministic_fixture_contents_and_cross_table_relations():
    for filename, content in generated_files().items():
        assert (ROOT / "data/fixtures" / filename).read_text() == content
    data = validate_fixtures()
    assert len(data["app.candidates"]) == 200
    assert len(data["app.jobs"]) == 50
    assert any(row["is_deleted"] for row in data["app.candidates"])
    assert any(row["experience_score"] is None for row in data["lake.matches"])


def test_fixture_ledger_matches_publisher_digest():
    data = validate_fixtures()
    (ledger,) = data["prismalake.published_runs"]
    assert ledger["content_sha256"] == compute_run_digest_from_rows(data["prismalake.matches"])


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
    row = {**fixture_data()["lake.matches"][0], **mutation}
    with pytest.raises((ValidationError, ValueError)):
        validate_row("lake.matches", row)


def test_embedding_dimension_norm_and_duplicate_keys():
    row = fixture_data()["lake.candidate_features"][0]
    with pytest.raises(ValidationError):
        validate_row("lake.candidate_features", {**row, "embedding": [1.0]})
    with pytest.raises(ValueError, match="unit L2 norm"):
        validate_row("lake.candidate_features", {**row, "embedding": [0.0] * 384})
    with pytest.raises(ValueError, match="Duplicate"):
        validate_rows("lake.candidate_features", [row, row])


def test_serving_preserves_uncertainty_and_only_accepts_lsh():
    assert set(schema("lake.matches")["properties"]) == set(
        schema("prismalake.matches")["properties"]
    )
    row = fixture_data()["prismalake.matches"][0]
    with pytest.raises(ValidationError):
        validate_row("prismalake.matches", {**row, "matcher": "keyword"})


@pytest.mark.parametrize(
    ("change", "is_valid"),
    [
        ({"matcher": "lsh"}, True),
        ({"stage": "ingest", "matcher": None}, True),
        ({"matcher": None}, False),
        ({"matcher": "invented"}, False),
        ({"stage": "ingest", "matcher": "lsh"}, False),
    ],
)
def test_manifest_matcher_is_required_exactly_for_match_events(change, is_valid):
    row = {**fixture_data()["lake.run_manifest"][0], "stage": "match", **change}
    if is_valid:
        validate_row("lake.run_manifest", row)
        return
    with pytest.raises(ValidationError):
        validate_row("lake.run_manifest", row)


def test_lake_matches_ddl_partitions_by_matcher_slice():
    assert "PARTITIONED BY (run_id, matcher)" in render()["iceberg.sql"]


def test_manifest_matcher_enum_tracks_lake_matches_enum():
    manifest = schema("lake.run_manifest")["properties"]["matcher"]["enum"]
    matches = schema("lake.matches")["properties"]["matcher"]["enum"]
    assert manifest == [*matches, None]


def test_nullable_enum_checks_values_only_and_stays_nullable(monkeypatch):
    """NULL passes a CHECK by itself, so a nullable enum lists only its values."""
    contract = {
        "title": "prismalake.enum_probe",
        "properties": {
            "id": {"type": "string", "x-spark-type": "STRING"},
            "status": {
                "type": ["string", "null"],
                "enum": ["a", "b's", None],
                "x-spark-type": "STRING",
            },
        },
        "x-primary-key": ["id"],
        "x-unique-keys": [],
    }
    monkeypatch.setattr("scripts.render_contracts.definitions", lambda: [contract])
    postgres = render()["postgres.sql"]
    assert "    status TEXT,\n" in postgres
    assert "CHECK (status IN ('a', 'b''s'))" in postgres
    table = postgres.split("prismalake.enum_probe", 1)[1].split(");", 1)[0]
    assert not [line for line in table.splitlines() if "status" in line and "NULL" in line]
