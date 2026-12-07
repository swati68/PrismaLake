from datetime import datetime, timedelta, timezone

import pytest

from common.spark import catalog_settings
from common.tables import LakeLayoutError, initialize_lake
from scripts.run_fixture_pipeline import (
    PipelineVerificationError,
    collect_contract_rows,
    verify_no_deleted_matches,
)

pytestmark = pytest.mark.integration


def test_fixture_verification_serializes_timestamps_in_utc(spark):
    session = spark.newSession()
    session.conf.set("spark.sql.session.timeZone", "America/New_York")
    instant = datetime(2026, 11, 27, 10, 30, 12, 123456, tzinfo=timezone(timedelta(hours=-5)))
    frame = session.createDataFrame([(instant, None)], "updated_at timestamp, title string")
    assert collect_contract_rows(frame) == [
        {"updated_at": "2026-11-27T15:30:12.123456Z", "title": None}
    ]


@pytest.mark.parametrize(
    ("entity", "key", "match_key"),
    [("candidates", "candidate_id", "candidate_020"), ("jobs", "job_id", "job_010")],
)
def test_fixture_pipeline_rejects_real_spark_join_to_deleted_entity(
    spark, config, loaded_fixtures, entity, key, match_key
):
    assert any(
        row[key] == match_key and row["is_deleted"] for row in loaded_fixtures[f"lake.{entity}"]
    )
    match = {"candidate_id": "candidate_001", "job_id": "job_001", key: match_key}
    frame = spark.createDataFrame([match])
    with pytest.raises(PipelineVerificationError, match=rf"deleted entity from lake\.{entity}"):
        verify_no_deleted_matches(spark, config, frame)


def test_existing_legacy_tables_are_detected_and_additively_migrated(spark, config, tmp_path):
    session = spark.newSession()
    catalog = {**config["catalog"], "name": "audit_layout", "warehouse": tmp_path.as_uri()}
    config = {**config, "catalog": catalog}
    for name, value in catalog_settings(catalog).items():
        session.conf.set(name, value)
    initialize_lake(session, config)
    session.sql("DROP TABLE audit_layout.lake.jobs")
    session.sql("ALTER TABLE audit_layout.lake.run_manifest DROP COLUMN matcher")
    with pytest.raises(LakeLayoutError, match=r"audit_layout\.lake\.run_manifest: schema differs"):
        initialize_lake(session, config)
    assert not session.catalog.tableExists("audit_layout.lake.jobs")
    session.sql(
        "ALTER TABLE audit_layout.lake.run_manifest ADD COLUMNS (matcher STRING AFTER stage)"
    )
    session.sql("ALTER TABLE audit_layout.lake.matches DROP PARTITION FIELD run_id")
    session.sql("ALTER TABLE audit_layout.lake.matches DROP PARTITION FIELD matcher")
    with pytest.raises(LakeLayoutError, match=r"audit_layout\.lake\.matches: partition spec"):
        initialize_lake(session, config)
    session.sql("ALTER TABLE audit_layout.lake.matches ADD PARTITION FIELD run_id")
    session.sql("ALTER TABLE audit_layout.lake.matches ADD PARTITION FIELD matcher")
    initialize_lake(session, config)
    assert session.catalog.tableExists("audit_layout.lake.jobs")
