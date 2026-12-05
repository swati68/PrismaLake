"""Distributed features over fixture raw tables with the image's MiniLM model."""

import os
from datetime import UTC, datetime

from common.config import ROOT
from common.contracts import read_jsonl, spark_rows, spark_schema, validate_rows
from stages.features import run


def raw_frame(spark, entity):
    table = f"lake.{entity}"
    rows = read_jsonl(ROOT / f"data/fixtures/lake_{entity}.jsonl")
    return spark.createDataFrame(spark_rows(table, rows), spark_schema(table)), rows


def as_json(row):
    return {
        key: value.astimezone(UTC).isoformat() if isinstance(value, datetime) else value
        for key, value in row.asDict(recursive=True).items()
    }


def test_features_cover_live_entities_and_meet_contracts(spark, monkeypatch):
    model_dir = os.environ.get("PRISMALAKE_MODEL_PATH")
    assert model_dir, "PRISMALAKE_MODEL_PATH must point at the model baked into the image"
    for entity, table in run.OUTPUTS.items():
        frame, rows = raw_frame(spark, entity)
        monkeypatch.setattr(run, "read_table", lambda *args, frame=frame, **kwargs: frame)
        live = run.read_live_entities(spark, {}, entity, None)
        result = run.compute_features(live, model_dir, "run-1", "m@rev;skill-dict-v1", table)
        output = [as_json(row) for row in result.collect()]
        validate_rows(table, output)
        id_key = "candidate_id" if entity == "candidates" else "job_id"
        expected = {r[id_key] for r in rows if not r["is_deleted"]}
        assert {row["id"] for row in output} == expected
