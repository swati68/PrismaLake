import copy
import uuid

import pytest
from psycopg import sql

from common.config import table_name
from common.contracts import spark_rows, spark_schema
from common.digest import compute_run_digest_from_rows
from common.jdbc import connect
from stages.publish.core import PublicationDecision
from stages.publish.serving import (
    prepare_staging,
    publish_staged_rows,
    stage_rows,
    staging_table_name,
)

ALTERNATE_MATCHES = "prismalake.matches_alternate"


def with_matches_table(config: dict, physical: str) -> dict:
    changed = copy.deepcopy(dict(config))
    changed["tables"]["prismalake.matches"] = physical
    return changed


def test_staging_name_follows_the_configured_matches_table():
    config = {"tables": {"prismalake.matches": ALTERNATE_MATCHES}}
    assert staging_table_name(config) == "prismalake.matches_alternate_staging"


@pytest.mark.parametrize(
    "physical", ["prismalake.matches; DROP TABLE x", "a.b.c", "prismalake." + "m" * 60]
)
def test_staging_name_rejects_unsafe_or_overlong_names(physical):
    with pytest.raises(ValueError):
        staging_table_name({"tables": {"prismalake.matches": physical}})


@pytest.fixture
def alternate_config(config):
    alternate = with_matches_table(config, ALTERNATE_MATCHES)
    tables = [ALTERNATE_MATCHES, staging_table_name(alternate)]
    with connect(config, "bootstrap") as connection:
        connection.execute(
            sql.SQL("CREATE TABLE IF NOT EXISTS {} (LIKE {} INCLUDING ALL)").format(
                sql.Identifier(*ALTERNATE_MATCHES.split(".")),
                sql.Identifier(*table_name(config, "prismalake.matches").split(".")),
            )
        )
        connection.execute(
            sql.SQL("GRANT SELECT, INSERT, UPDATE, DELETE ON {} TO prismalake_writer").format(
                sql.Identifier(*ALTERNATE_MATCHES.split("."))
            )
        )
    yield alternate
    with connect(config, "bootstrap") as connection:
        for table in tables:
            connection.execute(
                sql.SQL("DROP TABLE IF EXISTS {}").format(sql.Identifier(*table.split(".")))
            )


@pytest.mark.integration
def test_publish_uses_the_configured_matches_table_and_its_staging(
    spark, config, alternate_config, new_run_id, build_matches
):
    run_id = new_run_id()
    rows = build_matches(run_id, matchers=("lsh",))
    attempt_id = uuid.uuid4().hex
    prepare_staging(alternate_config)
    frame = spark.createDataFrame(spark_rows("lake.matches", rows), spark_schema("lake.matches"))
    stage_rows(frame, alternate_config, attempt_id)
    decision, inserted = publish_staged_rows(
        alternate_config,
        run_id,
        attempt_id=attempt_id,
        input_snapshot_id=None,
        row_count=len(rows),
        digest=compute_run_digest_from_rows(rows),
    )
    assert (decision, inserted) == (PublicationDecision.PUBLISH, len(rows))
    with connect(config, "serving") as connection:
        counts = [
            connection.execute(
                sql.SQL("SELECT count(*) FROM {} WHERE run_id = %s").format(
                    sql.Identifier(*table.split("."))
                ),
                (run_id,),
            ).fetchone()[0]
            for table in (
                ALTERNATE_MATCHES,
                table_name(config, "prismalake.matches"),
                staging_table_name(alternate_config),
            )
        ]
    assert counts == [len(rows), 0, 0]
