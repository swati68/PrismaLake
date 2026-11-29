import json
from uuid import uuid4

import pytest
from psycopg import sql

from common.contracts import schema
from common.jdbc import connect
from scripts.load_djinni import load_dataset, smoke_cleanup
from scripts.package_dataproc import smoke_fixture_rows
from scripts.prepare_djinni import csv_line

pytestmark = pytest.mark.integration


def test_batched_baseline_is_atomic_rerunnable_and_preserves_other_rows(config, tmp_path):
    namespace = f"djinni_test_{uuid4().hex}"
    endpoint = {
        **config,
        "tables": {
            **config["tables"],
            **{f"app.{entity}": f"{namespace}.{entity}" for entity in ("candidates", "jobs")},
        },
    }
    with connect(config, "bootstrap") as connection, connection.transaction():
        connection.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(namespace)))
        for entity, count in (("candidates", 2), ("jobs", 1)):
            target = sql.Identifier(namespace, entity)
            connection.execute(
                sql.SQL("CREATE TABLE {} (LIKE {} INCLUDING ALL)").format(
                    target, sql.Identifier("app", entity)
                )
            )
            columns = list(schema(f"app.{entity}")["properties"])
            rows = smoke_fixture_rows(entity, count)
            (tmp_path / f"{entity}.csv").write_text(
                csv_line(columns)
                + "".join(csv_line(row[field] for field in columns) for row in rows)
            )
        metadata = {
            "mode": "sample",
            "simulated_updated_at": "2000-01-01T00:00:00Z",
            "tables": {
                "app.candidates": {"final_rows": 2},
                "app.jobs": {"final_rows": 2},
            },
        }
        report = tmp_path / "report.json"
        report.write_text(json.dumps(metadata))
        with pytest.raises(ValueError, match="jobs.csv: expected 2"):
            load_dataset(connection, endpoint, tmp_path, "sample", 1)
        candidate_table = sql.Identifier(namespace, "candidates")
        assert connection.execute(
            sql.SQL("SELECT count(*) FROM {}").format(candidate_table)
        ).fetchone() == (0,)

        metadata["tables"]["app.jobs"]["final_rows"] = 1
        report.write_text(json.dumps(metadata))
        assert load_dataset(connection, endpoint, tmp_path, "sample", 1)["app.candidates"] == {
            "validated": 2,
            "inserted": 2,
            "unchanged": 0,
        }
        assert (
            load_dataset(connection, endpoint, tmp_path, "sample", 2)["app.candidates"]["inserted"]
            == 0
        )
        assert (
            load_dataset(connection, endpoint, tmp_path, "sample", 2, validate=True)["app.jobs"][
                "validated"
            ]
            == 1
        )

        # Add an unrelated ID, then verify stale confirmation cannot delete a changed fixture.
        connection.execute(
            sql.SQL(
                "INSERT INTO {} (candidate_id, resume_text, updated_at, is_deleted) "
                "VALUES ('unrelated', '', now(), false)"
            ).format(candidate_table)
        )
        preview = smoke_cleanup(connection, endpoint)
        assert preview["state"] == "initial"
        with pytest.raises(ValueError, match="Confirmation does not match"):
            smoke_cleanup(connection, endpoint, "wrong")
        connection.execute(
            sql.SQL("UPDATE {} SET title='changed' WHERE candidate_id='candidate_001'").format(
                candidate_table
            )
        )
        with pytest.raises(ValueError, match="exact known smoke cohort"):
            smoke_cleanup(connection, endpoint, preview["confirmation"])
        with pytest.raises(ValueError, match="differs from the prepared baseline"):
            load_dataset(connection, endpoint, tmp_path, "sample", 2)
        connection.execute(
            sql.SQL(
                "UPDATE {} SET title='Synthetic profile 1' WHERE candidate_id='candidate_001'"
            ).format(candidate_table)
        )
        assert smoke_cleanup(connection, endpoint, preview["confirmation"])["deleted"]
        assert connection.execute(
            sql.SQL("SELECT candidate_id FROM {}").format(candidate_table)
        ).fetchall() == [("unrelated",)]
        connection.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(namespace)))
