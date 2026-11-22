from datetime import datetime, timezone

import psycopg
import pytest

from common.contracts import schema
from common.jdbc import connect
from scripts.load_fixtures import seed_postgres

pytestmark = pytest.mark.integration


def test_postgres16_pgvector_and_source_permissions(config):
    with connect(config, "bootstrap") as connection:
        assert int(connection.execute("SHOW server_version_num").fetchone()[0]) // 10000 == 16
        assert (
            connection.execute(
                "SELECT extversion FROM pg_extension WHERE extname='vector'"
            ).fetchone()[0]
            == "0.8.0"
        )
        assert (
            connection.execute("SELECT '[1,0,0]'::vector <=> '[1,0,0]'::vector").fetchone()[0]
            == 0.0
        )
    with connect(config, "source") as connection:
        assert connection.execute("SHOW timezone").fetchone()[0] == "UTC"
        assert not connection.execute(
            "SELECT has_table_privilege(current_user, 'app.candidates', 'INSERT')"
        ).fetchone()[0]
        assert not connection.execute(
            "SELECT has_schema_privilege(current_user, 'prismalake', 'CREATE')"
        ).fetchone()[0]
    with connect(config, "serving") as connection:
        assert connection.execute(
            "SELECT has_schema_privilege(current_user, 'prismalake', 'CREATE')"
        ).fetchone()[0]
        assert not connection.execute(
            "SELECT has_schema_privilege(current_user, 'app', 'USAGE')"
        ).fetchone()[0]
        assert not connection.execute(
            "SELECT has_table_privilege(current_user, 'prismalake.published_runs', 'DELETE')"
        ).fetchone()[0]


def test_postgres_columns_match_official_contracts(config):
    with connect(config, "bootstrap") as connection:
        for logical in (
            "app.candidates",
            "app.jobs",
            "prismalake.matches",
            "prismalake.published_runs",
        ):
            namespace, name = logical.split(".")
            rows = connection.execute(
                "SELECT column_name, is_nullable FROM information_schema.columns "
                "WHERE table_schema=%s AND table_name=%s ORDER BY ordinal_position",
                (namespace, name),
            ).fetchall()
            fields = schema(logical)["properties"]
            assert [row[0] for row in rows] == list(fields)
            assert [row[1] == "YES" for row in rows] == [
                "null" in field["type"] for field in fields.values()
            ]


def test_seed_rerun_and_latest_successful_view(config, loaded_fixtures):
    seed_postgres(config, loaded_fixtures)
    with connect(config, "serving") as connection:
        assert (
            connection.execute(
                "SELECT count(*) FROM prismalake.matches WHERE run_id='fixture-v1'"
            ).fetchone()[0]
            == 225
        )
        assert (
            connection.execute("SELECT count(*) FROM prismalake.latest_matches").fetchone()[0]
            == 225
        )
    # Simulate a successful EMPTY publication as metadata only; roll back test state.
    with connect(config, "bootstrap") as connection:
        connection.execute(
            "INSERT INTO prismalake.published_runs VALUES (%s,%s,NULL,0,%s)",
            ("integration-empty-run", datetime(2099, 1, 1, tzinfo=timezone.utc), "0" * 64),
        )
        assert (
            connection.execute("SELECT count(*) FROM prismalake.latest_matches").fetchone()[0] == 0
        )
        connection.rollback()
    with connect(config, "serving") as connection:
        assert (
            connection.execute("SELECT count(*) FROM prismalake.latest_matches").fetchone()[0]
            == 225
        )


def test_database_rejects_invalid_match_bounds(config, loaded_fixtures):
    with pytest.raises(psycopg.errors.CheckViolation):
        with connect(config, "bootstrap") as connection:
            connection.execute(
                "UPDATE prismalake.matches SET score_low=1.0 WHERE run_id='fixture-v1'"
            )


def test_fixture_reload_rejects_changed_immutable_metadata(config, loaded_fixtures):
    row = {**loaded_fixtures["prismalake.published_runs"][0], "row_count": 999}
    with pytest.raises(ValueError, match="Conflicting immutable"):
        seed_postgres(config, {"prismalake.published_runs": [row]})
