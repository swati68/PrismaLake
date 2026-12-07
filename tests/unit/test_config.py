import pytest

from common.config import ROOT, identifier, load_config, redacted, table_name

LOCAL_ENV = {
    name: "unit-test-only"
    for name in (
        "LOCAL_SOURCE_PASSWORD",
        "LOCAL_SERVING_PASSWORD",
        "LOCAL_POSTGRES_PASSWORD",
    )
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
REMOTE_SCALE_ENV = {
    f"DATAPROC_ICEBERG_WAREHOUSE_{factor}X": f"{REMOTE_ENV['DATAPROC_ICEBERG_WAREHOUSE']}-{factor}x"
    for factor in (1, 10, 100)
}


def test_local_and_scale_overlay():
    config = load_config(
        ROOT / "conf/local.yaml",
        [ROOT / "conf/local_scale_10x.yaml"],
        environ=LOCAL_ENV,
    )
    assert config["scale"]["factor"] == 10
    assert config["scale"]["synthetic_direct_to_lake"] is True
    assert config["scale"]["source_warehouse"] == "file:///warehouse/local/source"
    assert table_name(config, "lake.matches") == "prismalake.lake.matches"
    assert table_name(config, "app.jobs") == "app.jobs"
    assert redacted(config)["postgres"]["source"]["password"] == "<redacted>"  # noqa: S105 - redaction marker, not a secret
    assert "unit-test-only" not in repr(config)


def test_default_profiles_skip_legacy_root_and_accept_the_same_explicit_override():
    local_profile = ROOT / "conf/local.yaml"
    local = load_config(local_profile, environ=LOCAL_ENV)
    assert local["catalog"]["warehouse"] == "file:///warehouse/local/source"
    env = {**LOCAL_ENV, "PRISMALAKE_LOCAL_WAREHOUSE": "file:///warehouse/explicit/source"}
    assert (
        load_config(local_profile, environ=env)["catalog"]["warehouse"]
        == env["PRISMALAKE_LOCAL_WAREHOUSE"]
    )
    for factor in (1, 10, 100):
        derived_profile = ROOT / f"conf/local_scale_{factor}x.yaml"
        derived = load_config(derived_profile, environ=LOCAL_ENV)
        assert derived["scale"]["source_warehouse"] == local["catalog"]["warehouse"]
        assert (
            load_config(derived_profile, environ=env)["scale"]["source_warehouse"]
            == env["PRISMALAKE_LOCAL_WAREHOUSE"]
        )


def test_local_database_override_propagates_to_jdbc_and_all_roles():
    config = load_config(
        ROOT / "conf/local.yaml",
        environ={**LOCAL_ENV, "PRISMALAKE_LOCAL_POSTGRES_DATABASE": "isolated_test"},
    )
    for role in ("source", "serving", "bootstrap"):
        assert config["postgres"][role]["database"] == "isolated_test"
        assert (
            config["postgres"][role]["jdbc_url"] == "jdbc:postgresql://postgres:5432/isolated_test"
        )


def test_remote_configs_do_not_require_local_secrets():
    dataproc = load_config(ROOT / "conf/dataproc.yaml", environ=REMOTE_ENV)
    supabase = load_config(ROOT / "conf/supabase.yaml", environ=REMOTE_ENV)
    assert dataproc["catalog"]["warehouse"].startswith("hdfs://")
    assert dataproc["spark"]["master"] is None
    assert "bootstrap" not in supabase["postgres"]
    assert supabase["postgres"]["serving"]["sslmode"] == "verify-full"
    assert supabase["catalog"]["warehouse"] == "file:///warehouse/supabase/source"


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
    env = {
        **REMOTE_ENV,
        "REMOTE_POSTGRES_JDBC_URL": "jdbc:postgresql://user:secret@host/demo",
    }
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


@pytest.mark.parametrize("factor", [1, 10, 100])
def test_dataproc_scale_profiles_are_standalone_and_isolated(factor):
    baseline = REMOTE_ENV["DATAPROC_ICEBERG_WAREHOUSE"]
    target = f"{baseline}-{factor}x"
    env = {**REMOTE_ENV, **REMOTE_SCALE_ENV}
    config = load_config(ROOT / f"conf/scale_{factor}x.yaml", environ=env)
    assert config["scale"]["source_warehouse"] == baseline
    assert config["catalog"]["warehouse"] == target
    assert config["scale"]["factor"] == factor
    assert config["scale"]["synthetic_direct_to_lake"] == (factor != 1)


def test_scale_requires_disjoint_paths_and_needs_no_credentials_for_lake_only():
    env = {
        **{key: value for key, value in REMOTE_ENV.items() if key.startswith("DATAPROC_")},
        **REMOTE_SCALE_ENV,
    }
    env["DATAPROC_ICEBERG_WAREHOUSE_10X"] = env["DATAPROC_ICEBERG_WAREHOUSE"] + "/alias/.."
    with pytest.raises(ValueError, match="disjoint"):
        load_config(ROOT / "conf/scale_10x.yaml", environ=env, lake_only=True)
    env["DATAPROC_ICEBERG_WAREHOUSE_10X"] = env["DATAPROC_ICEBERG_WAREHOUSE"] + "-10x"
    assert load_config(ROOT / "conf/scale_10x.yaml", environ=env, lake_only=True)["postgres"] == {}


def test_dataproc_scale_requires_other_roots_even_for_one_case():
    env = {**REMOTE_ENV, "DATAPROC_ICEBERG_WAREHOUSE_10X": "hdfs:///ten"}
    with pytest.raises(ValueError, match="require all 1x, 10x and 100x"):
        load_config(ROOT / "conf/scale_10x.yaml", environ=env, lake_only=True)


@pytest.mark.parametrize("profile", ["dataproc", "scale_1x", "scale_10x", "scale_100x"])
def test_every_dataproc_profile_rejects_overlap_between_other_destinations(profile):
    env = {
        **REMOTE_ENV,
        "DATAPROC_ICEBERG_WAREHOUSE_1X": "hdfs://test.invalid/derived-1x",
        "DATAPROC_ICEBERG_WAREHOUSE_10X": "hdfs://test.invalid/shared",
        "DATAPROC_ICEBERG_WAREHOUSE_100X": "hdfs://alias.invalid/dir/../shared/%63hild",
    }
    with pytest.raises(ValueError, match="pairwise disjoint"):
        load_config(ROOT / f"conf/{profile}.yaml", environ=env, lake_only=True)


def test_local_scale_rejects_sibling_symlink_aliases(tmp_path):
    destination = tmp_path / "real"
    destination.mkdir()
    alias = tmp_path / "alias"
    alias.symlink_to(destination, target_is_directory=True)
    env = {
        "PRISMALAKE_LOCAL_WAREHOUSE_10X": destination.as_uri(),
        "PRISMALAKE_LOCAL_WAREHOUSE_100X": alias.as_uri(),
    }
    with pytest.raises(ValueError, match="pairwise disjoint"):
        load_config(ROOT / "conf/local_scale_1x.yaml", environ=env, lake_only=True)


@pytest.mark.parametrize(
    ("content", "message"), [("scale: {}\n", "version"), ("version: 1\n", "postgres")]
)
def test_incomplete_profile_errors_report_the_missing_section(tmp_path, content, message):
    profile = tmp_path / "bad.yaml"
    profile.write_text(content)
    with pytest.raises(ValueError, match=message):
        load_config(profile)


def test_non_mapping_config_rejected(tmp_path):
    (tmp_path / "list.yaml").write_text("- local\n")
    with pytest.raises(TypeError, match="mapping"):
        load_config(tmp_path / "list.yaml")


@pytest.mark.parametrize(
    "matching",
    [
        "weights: {semantic: .nan, skill: 0.3, experience: 0.2}",
        "weights: {semantic: .inf, skill: 0.3, experience: 0.2}",
        "baseline_job_sample: null",
        "baseline_job_sample: 1001",
        "lsh: {max_distance: 3}",
        "lsh: {num_hash_tables: 0}",
    ],
)
def test_rejects_invalid_matching_config(tmp_path, matching):
    (tmp_path / "bad.yaml").write_text(
        f"extends: {ROOT}/conf/local.yaml\nmatching:\n  {matching}\n"
    )
    with pytest.raises(ValueError, match="matching"):
        load_config(tmp_path / "bad.yaml", environ=LOCAL_ENV)
