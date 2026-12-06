"""The analyze entry point on the seeded fixture lake."""

import pytest
from conftest import count_rows, with_analysis
from pyspark.sql import functions as sf

from analysis.proxy_groups import MissingEdgesError
from analysis.results import ANALYSIS_TABLES
from analysis.run import (
    analyze_run,
    is_synthetic,
    parse_arguments,
    resolve_candidates_snapshot,
)
from common.config import Config, table_name
from common.contracts import schema
from common.jdbc import connect
from common.tables import append_rows, current_snapshot_id, read_table
from scripts.validate_fixtures import validate_fixtures

FIXTURE_RUN = "fixture-v1"
IDENTIFYING_COLUMNS = {"candidate_id", "job_id", "id", "resume_text", "title", "skills_text"}


@pytest.fixture
def analyzed(spark, config, fixture_lake, clean_results):
    clean_results.append(FIXTURE_RUN)

    def run(**settings):
        return analyze_run(spark, with_analysis(config, **settings), FIXTURE_RUN)

    return run


def run_row(config) -> dict:
    with connect(config, "serving") as connection:
        cursor = connection.execute(
            "SELECT * FROM prismalake.analysis_runs WHERE run_id = %s", (FIXTURE_RUN,)
        )
        names = [column.name for column in cursor.description]
        return dict(zip(names, cursor.fetchone(), strict=True))


def test_analyze_writes_every_result_table(analyzed, config):
    outcome = analyzed(min_group_size=1)
    assert outcome.rows_written > 0
    assert outcome.pool_candidates > 0
    for logical in ANALYSIS_TABLES:
        # Nothing is suppressed at size 1; the fixture's manifest events are not loaded.
        if logical not in {
            "prismalake.analysis_stage_timings",
            "prismalake.analysis_suppressed_groups",
        }:
            assert count_rows(config, logical, FIXTURE_RUN) > 0, logical


def test_default_minimum_merges_small_groups_so_none_can_be_recovered(analyzed, config):
    analyzed()
    pool = run_row(config)["pool_candidates"]
    with connect(config, "serving") as connection:
        suppressed = connection.execute(
            "SELECT count(*) FROM prismalake.analysis_suppressed_groups WHERE run_id = %s",
            (FIXTURE_RUN,),
        ).fetchone()[0]
        per_proxy = connection.execute(
            "SELECT proxy, min(pool_candidates), sum(pool_candidates) "
            "FROM prismalake.analysis_matcher_shift WHERE run_id = %s GROUP BY proxy",
            (FIXTURE_RUN,),
        ).fetchall()
        smallest_visible = connection.execute(
            "SELECT min(pool_candidates) FROM prismalake.analysis_visibility WHERE run_id = %s",
            (FIXTURE_RUN,),
        ).fetchone()[0]
    assert suppressed > 0
    assert per_proxy
    for proxy, smallest, total in per_proxy:
        assert smallest >= 20, proxy
        assert total == pool, proxy
    assert smallest_visible >= 20


def test_suppressed_groups_carry_no_counts():
    assert set(schema("prismalake.analysis_suppressed_groups")["properties"]) == {
        "run_id",
        "proxy",
        "proxy_group",
        "is_left_out",
    }


def test_results_hold_no_ids_or_text():
    for logical in ANALYSIS_TABLES:
        assert not IDENTIFYING_COLUMNS & set(schema(logical)["properties"]), logical


def test_manifest_gets_one_analyze_event_with_matches_snapshot(analyzed, spark, config):
    outcome = analyzed(min_group_size=1)
    events = (
        read_table(spark, config, "lake.run_manifest")
        .where((sf.col("run_id") == FIXTURE_RUN) & (sf.col("stage") == "analyze"))
        .orderBy(sf.col("started_at").desc())
        .collect()
    )
    assert events[0]["status"] == "SUCCEEDED"
    assert events[0]["input_snapshot_id"] == outcome.input_snapshot_id
    assert events[0]["rows_out"] == outcome.rows_written
    assert run_row(config)["matches_snapshot_id"] == outcome.input_snapshot_id


def analyze_events(spark, config) -> int:
    manifest = read_table(spark, config, "lake.run_manifest")
    return manifest.where(
        (sf.col("run_id") == FIXTURE_RUN) & (sf.col("stage") == "analyze")
    ).count()


def test_scale_run_without_profile_length_edges_fails_before_logging(spark, config, fixture_lake):
    scaled = Config({**with_analysis(config, profile_length_edges=None), "scale": {"factor": 10}})
    events_before = analyze_events(spark, config)
    with pytest.raises(MissingEdgesError):
        analyze_run(spark, scaled, FIXTURE_RUN)
    assert analyze_events(spark, config) == events_before


def test_computed_edges_are_recorded_with_source_computed(analyzed, config):
    analyzed(min_group_size=1, profile_length_edges=None)
    row = run_row(config)
    assert row["edges_source"] == "computed"
    edges = [row[f"profile_length_edge_{q}"] for q in (25, 50, 75)]
    assert edges == sorted(edges)


def test_configured_edges_are_recorded_with_source_config(analyzed, config):
    analyzed(min_group_size=1, profile_length_edges=[100, 200, 300])
    row = run_row(config)
    assert (row["edges_source"], row["profile_length_edge_50"]) == ("config", 200)


def test_fixture_run_is_marked_synthetic(analyzed, config):
    analyzed(min_group_size=1)
    assert run_row(config)["is_synthetic"] is True


REAL_MODEL = "all-MiniLM-L6-v2"


def test_any_run_over_synthetic_features_is_synthetic():
    assert is_synthetic(1, ["synthetic-onehot-fixture-v1"], "ci-1-1") is True
    assert is_synthetic(1, [REAL_MODEL, "synthetic-onehot-fixture-v1"], "ci-1-1") is True


def test_scale_run_is_synthetic_whatever_its_model():
    assert is_synthetic(10, [REAL_MODEL], "scale-10x") is True


def test_fixture_run_id_is_synthetic_whatever_its_model():
    assert is_synthetic(1, [REAL_MODEL], "fixture-v2") is True


def test_run_without_model_versions_is_synthetic():
    """Fail closed: features that do not say what produced them are not reported as findings."""
    assert is_synthetic(1, [], "real-1") is True


def test_run_with_only_null_model_versions_is_synthetic():
    assert is_synthetic(1, [None], "real-1") is True


def test_1x_run_over_real_features_is_not_synthetic():
    assert is_synthetic(1, [REAL_MODEL], "real-1") is False


def test_fixture_features_mark_a_run_synthetic_whatever_its_run_id():
    """CI analyzes fixture data as ci-<id>; the features' model version marks it synthetic."""
    versions = {row["model_version"] for row in validate_fixtures()["lake.candidate_features"]}
    assert is_synthetic(1, sorted(versions), "ci-1-1") is True


def test_rerun_replaces_the_results(analyzed, config):
    analyzed(min_group_size=1)
    first = count_rows(config, "prismalake.analysis_visibility", FIXTURE_RUN)
    analyzed(min_group_size=1)
    assert count_rows(config, "prismalake.analysis_visibility", FIXTURE_RUN) == first


def test_stage_timings_copy_the_runs_manifest_events(analyzed, spark, config):
    analyzed(min_group_size=1)
    events = (
        read_table(spark, config, "lake.run_manifest")
        .where((sf.col("run_id") == FIXTURE_RUN) & (sf.col("stage") != "analyze"))
        .count()
    )
    assert count_rows(config, "prismalake.analysis_stage_timings", FIXTURE_RUN) >= events


def features_event(finished_at: str, snapshot_id: int, **overrides) -> dict:
    timestamp = f"2026-11-20T{finished_at}:00+00:00"
    return {
        "stage": "features",
        "started_at": timestamp,
        "finished_at": timestamp,
        "input_snapshot_id": snapshot_id,
        **overrides,
    }


def test_candidates_snapshot_is_the_latest_succeeded_features_event(frame):
    manifest = frame(
        "lake.run_manifest",
        [
            features_event("01:00", 5),
            features_event("03:00", 7),
            features_event("04:00", 9, status="FAILED"),
            features_event("05:00", 11, stage="ingest"),
        ],
    )
    assert resolve_candidates_snapshot(manifest, current_snapshot_id=42) == (7, "features_event")


def test_candidates_snapshot_ties_on_finished_at_go_to_the_larger_snapshot(frame):
    manifest = frame(
        "lake.run_manifest",
        [
            features_event("03:00", snapshot_id, started_at=f"2026-11-20T02:0{index}:00+00:00")
            for index, snapshot_id in enumerate((7, 9, 8))
        ],
    )
    assert resolve_candidates_snapshot(manifest, current_snapshot_id=42) == (9, "features_event")


def test_candidates_snapshot_falls_back_to_current_without_features_event(frame):
    manifest = frame("lake.run_manifest", [features_event("05:00", 11, stage="ingest")])
    assert resolve_candidates_snapshot(manifest, current_snapshot_id=42) == (42, "current")


def test_fixture_run_records_the_current_candidates_snapshot(analyzed, spark, config):
    analyzed(min_group_size=1)
    row = run_row(config)
    assert row["candidates_snapshot_source"] == "current"
    assert row["candidates_snapshot_id"] == current_snapshot_id(spark, config, "lake.candidates")


PROBE_STARTED_AT = "2026-11-20T23:59:00+00:00"


@pytest.fixture
def features_event_at_seed(spark, config, fixture_lake, frame):
    """A features event for the fixture run naming the seeded candidates snapshot, then more
    candidates. Afterwards both tables return to their earlier snapshots, so the
    session-scoped lake is as other tests expect it."""
    seeded = current_snapshot_id(spark, config, "lake.candidates")
    manifest_before = current_snapshot_id(spark, config, "lake.run_manifest")
    event = features_event("23:59", seeded, run_id=FIXTURE_RUN, started_at=PROBE_STARTED_AT)
    try:
        append_rows(frame("lake.run_manifest", [event]), config, "lake.run_manifest")
        late = {"candidate_id": "late-candidate", "is_deleted": False}
        append_rows(frame("lake.candidates", [late]), config, "lake.candidates")
        yield seeded
    finally:
        restore_snapshot(spark, config, "lake.candidates", seeded)
        if manifest_before is not None:
            restore_snapshot(spark, config, "lake.run_manifest", manifest_before)
        else:
            # An empty table has no snapshot to return to; remove only the probe event.
            spark.sql(
                f"DELETE FROM {table_name(config, 'lake.run_manifest')} "  # noqa: S608 - names from config
                f"WHERE run_id = '{FIXTURE_RUN}' AND stage = 'features' "
                f"AND started_at = TIMESTAMP '{PROBE_STARTED_AT}'"
            )


def restore_snapshot(spark, config, logical: str, snapshot_id: int) -> None:
    """Make snapshot_id current again unless it already is."""
    if current_snapshot_id(spark, config, logical) == snapshot_id:
        return
    table = table_name(config, logical).split(".", 1)[1]
    spark.sql(
        f"CALL {config['catalog']['name']}.system.rollback_to_snapshot("  # noqa: S608 - names from config
        f"table => '{table}', snapshot_id => {int(snapshot_id)})"
    )


def test_pool_is_read_at_the_features_events_candidates_snapshot(
    analyzed, spark, config, features_event_at_seed
):
    seeded = features_event_at_seed
    pool_at_seed = (
        read_table(spark, config, "lake.candidates", snapshot_id=seeded)
        .where(~sf.col("is_deleted"))
        .count()
    )
    pool_now = read_table(spark, config, "lake.candidates").where(~sf.col("is_deleted")).count()
    assert pool_now == pool_at_seed + 1
    outcome = analyzed(min_group_size=1)
    row = run_row(config)
    assert outcome.pool_candidates == pool_at_seed
    assert (row["candidates_snapshot_id"], row["candidates_snapshot_source"]) == (
        seeded,
        "features_event",
    )


def test_arguments_require_a_run_id():
    with pytest.raises(SystemExit):
        parse_arguments(["--config", "conf/local.yaml", "--run-id", " "])
