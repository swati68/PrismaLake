import pytest

from common.config import ROOT, identifier, load_config, redacted, table_name

LOCAL_ENV = {
    name: "unit-test-only"
    for name in ("LOCAL_SOURCE_PASSWORD", "LOCAL_SERVING_PASSWORD", "LOCAL_POSTGRES_PASSWORD")
}
REMOTE_ENV = {
    "DATAPROC_ICEBERG_WAREHOUSE": "hdfs://verified-host.invalid/user/test/warehouse",
    "DATAPROC_NUM_EXECUTORS": "2",
    "DATAPROC_ICEBERG_JAR": "hdfs:///dependencies/iceberg.jar",
    "DATAPROC_POSTGRES_JAR": "hdfs:///dependencies/postgresql.jar",
    "REMOTE_POSTGRES_HOST": "postgres.example.invalid",
    "REMOTE_POSTGRES_DATABASE": "demo",
    "REMOTE_POSTGRES_JDBC_URL": "jdbc:postgresql://postgres.example.invalid:5432/demo",
    "REMOTE_POSTGRES_READ_USER": "read_test",
    "REMOTE_POSTGRES_READ_PASSWORD": "unit-test-only",
    "REMOTE_POSTGRES_WRITE_USER": "write_test",
    "REMOTE_POSTGRES_WRITE_PASSWORD": "unit-test-only",
}


def test_local_and_scale_overlay():
    config = load_config(
        ROOT / "conf/local.yaml", [ROOT / "conf/scale_10x.yaml"], environ=LOCAL_ENV
    )
    assert config["scale"] == {"factor": 10, "synthetic_direct_to_lake": True}
    assert table_name(config, "lake.matches") == "prismalake.lake.matches"
    assert table_name(config, "app.jobs") == "app.jobs"
    assert redacted(config)["postgres"]["source"]["password"] == "<redacted>"  # noqa: S105 - redaction marker, not a secret
    assert "unit-test-only" not in repr(config)


def test_remote_configs_do_not_require_local_secrets():
    dataproc = load_config(ROOT / "conf/dataproc.yaml", environ=REMOTE_ENV)
    supabase = load_config(ROOT / "conf/supabase.yaml", environ=REMOTE_ENV)
    assert dataproc["catalog"]["warehouse"].startswith("hdfs://")
    assert dataproc["spark"]["master"] is None
    assert "bootstrap" not in supabase["postgres"]
    assert supabase["postgres"]["serving"]["sslmode"] == "verify-full"


def test_missing_remote_values_fail_closed():
    with pytest.raises(ValueError, match="Missing required environment"):
        load_config(ROOT / "conf/dataproc.yaml", environ={})


@pytest.mark.parametrize("value", ["lake.jobs; DROP TABLE app.jobs", "x--", "x..y", "", "1table"])
def test_unsafe_identifiers_rejected(value):
    with pytest.raises(ValueError):
        identifier(value)


def test_inheritance_cycle_rejected(tmp_path):
    (tmp_path / "a.yaml").write_text("extends: b.yaml\n")
    (tmp_path / "b.yaml").write_text("extends: a.yaml\n")
    with pytest.raises(ValueError, match="cycle"):
        load_config(tmp_path / "a.yaml")


def test_jdbc_credentials_and_non_hdfs_dataproc_rejected():
    env = {**REMOTE_ENV, "REMOTE_POSTGRES_JDBC_URL": "jdbc:postgresql://user:secret@host/demo"}
    with pytest.raises(ValueError, match="credentials"):
        load_config(ROOT / "conf/dataproc.yaml", environ=env)
    with pytest.raises(ValueError, match="HDFS"):
        load_config(
            ROOT / "conf/dataproc.yaml",
            environ={**REMOTE_ENV, "DATAPROC_ICEBERG_WAREHOUSE": "file:///tmp/lake"},
        )


def test_remote_tls_cannot_be_disabled():
    with pytest.raises(ValueError, match="TLS"):
        load_config(
            ROOT / "conf/dataproc.yaml",
            environ={**REMOTE_ENV, "REMOTE_POSTGRES_SSLMODE": "disable"},
        )


def test_non_mapping_config_rejected(tmp_path):
    (tmp_path / "list.yaml").write_text("- local\n")
    with pytest.raises(TypeError, match="mapping"):
        load_config(tmp_path / "list.yaml")
