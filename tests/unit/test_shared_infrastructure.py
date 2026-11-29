import subprocess
import sys
from pathlib import Path
from unittest.mock import Mock

import pytest
from jsonschema import ValidationError
from pyspark.sql import SparkSession

from common import contracts
from common.config import ROOT
from common.spark import create_spark
from common.tables import append_rows, read_table, replace_fixture_table
from infrastructure import fetch_jars
from scripts.init_env import FERNET_KEY, PASSWORD_KEYS, populate_template


def test_schema_and_validator_reuse_for_a_thousand_rows(monkeypatch):
    contracts._schema.cache_clear()
    contracts._validator.cache_clear()
    read_text = Path.read_text
    read_paths = []
    constructor = Mock(wraps=contracts.Draft202012Validator)

    def counted_read(path, *args, **kwargs):
        read_paths.append(path.name)
        return read_text(path, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", counted_read)
    monkeypatch.setattr(contracts, "Draft202012Validator", constructor)
    rows = [
        {"table_name": f"source_{index}", "watermark": "2026-11-27T00:00:00Z"}
        for index in range(1000)
    ]
    try:
        contracts.validate_rows("lake.ingestion_state", rows)
        contracts.validate_row("lake.ingestion_state", rows[0])
        assert read_paths == ["lake_ingestion_state.schema.json"]
        constructor.assert_called_once()
    finally:
        contracts._schema.cache_clear()
        contracts._validator.cache_clear()


def test_public_schema_mutation_does_not_change_frozen_validation():
    definition = contracts.schema("lake.ingestion_state")
    definition["required"].remove("watermark")
    with pytest.raises(ValidationError, match="watermark"):
        contracts.validate_row("lake.ingestion_state", {"table_name": "test"})


def test_pipeline_gate_raises_with_python_optimization():
    run = subprocess.run(
        [
            sys.executable,
            "-O",
            "-c",
            "from scripts.run_fixture_pipeline import require; require(False, 'test gate failed')",
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert run.returncode != 0
    assert "PipelineVerificationError: test gate failed" in run.stderr


def test_spark_factory_preserves_python_selection_and_rejects_catalog_overrides(monkeypatch):
    config = {
        "catalog": {"name": "audit_lake", "type": "hadoop", "warehouse": "file:///warehouse"},
        "spark": {"conf": {"spark.sql.catalog.audit_lake.warehouse": "file:///other"}},
    }
    with pytest.raises(ValueError, match="cannot override"):
        create_spark(config)
    config["spark"]["conf"].clear()
    monkeypatch.delenv("PYSPARK_PYTHON", raising=False)
    monkeypatch.setattr(SparkSession, "builder", Mock())
    create_spark(config)
    import os

    assert "PYSPARK_PYTHON" not in os.environ


def test_credential_template_requires_every_key_and_handles_final_assignment():
    keys = [*PASSWORD_KEYS, FERNET_KEY]
    template = "\n".join(f"{key}=" for key in keys)
    populated = dict(line.split("=", 1) for line in populate_template(template).splitlines())
    assert set(populated) == set(keys)
    assert all(populated.values())
    with pytest.raises(ValueError, match=FERNET_KEY):
        populate_template("\n".join(f"{key}=" for key in PASSWORD_KEYS))
    with pytest.raises(ValueError, match="Duplicate"):
        populate_template(f"{template}\n{PASSWORD_KEYS[0]}=\n")


def test_jar_fetch_creates_target_and_writes_only_verified_contents(tmp_path, monkeypatch):
    from hashlib import sha256
    from io import BytesIO

    payload = b"fixture jar bytes"
    monkeypatch.setattr(
        fetch_jars, "ARTIFACTS", [("test/jar", "sha256", sha256(payload).hexdigest())]
    )
    monkeypatch.setattr(
        fetch_jars.urllib.request, "urlopen", lambda *args, **kwargs: BytesIO(payload)
    )
    target = tmp_path / "missing" / "jars"
    fetch_jars.fetch_jars(target)
    assert (target / "jar").read_bytes() == payload
    monkeypatch.setattr(
        fetch_jars.urllib.request, "urlopen", lambda *args, **kwargs: BytesIO(b"wrong")
    )
    with pytest.raises(RuntimeError, match="checksum"):
        fetch_jars.fetch_jars(target)
    assert (target / "jar").read_bytes() == payload


def test_postgres_pattern_uses_the_same_escaping_as_enum():
    from scripts.render_contracts import postgres_constraints

    assert postgres_constraints(
        "tag",
        {
            "x-spark-type": "STRING",
            "enum": ["O'Brien"],
            "pattern": "^O'Brien$",
        },
    ) == ["tag IN ('O''Brien')", "tag ~ '^O''Brien$'"]


def test_table_guards_reject_unsupported_writes_and_snapshot_reads():
    config = {"environment": "dataproc", "tables": {"app.jobs": "app.jobs"}}
    with pytest.raises(ValueError, match="Snapshot reads require an Iceberg table"):
        read_table(None, config, "app.jobs", snapshot_id=1)
    with pytest.raises(ValueError, match="restricted to Iceberg"):
        append_rows(None, config, "app.jobs")
    with pytest.raises(ValueError, match="local-only"):
        replace_fixture_table(None, config, "lake.jobs")
