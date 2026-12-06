"""Writing one run's analysis rows to PostgreSQL in one transaction (ADR 5 D2)."""

import psycopg
import pytest
from conftest import count_rows
from jsonschema import ValidationError

import analysis.results as results_module
from analysis.results import ANALYSIS_TABLES, write_results


def sample_results(run_id: str, groups: tuple[str, ...] = ("junior",)) -> dict[str, list[dict]]:
    group_rows = [{"run_id": run_id, "proxy": "experience", "proxy_group": g} for g in groups]
    return {
        "prismalake.analysis_runs": [
            {
                "run_id": run_id,
                "analyzed_at": "2026-12-06T00:00:00+00:00",
                "candidates_snapshot_id": 1,
                "candidates_snapshot_source": "current",
                "jobs_snapshot_id": 1,
                "candidate_features_snapshot_id": 1,
                "matches_snapshot_id": 1,
                "run_manifest_snapshot_id": None,
                "model_version": "test-model",
                "min_group_size": 20,
                "category_min_share": 0.01,
                "loss_bin_width": 0.05,
                "quantile_relative_error": 0.001,
                "experience_edges": "1, 3, 5, 10",
                "profile_length_edge_25": 10,
                "profile_length_edge_50": 20,
                "profile_length_edge_75": 30,
                "edges_source": "computed",
                "pool_candidates": 40,
                "slots_outside_pool": 0,
                "is_synthetic": True,
            }
        ],
        "prismalake.analysis_information_loss": [
            {
                **row,
                "candidates": 20,
                "missing_features": 0,
                **dict.fromkeys(("p10", "p25", "p50", "p75", "p90", "mean"), 0.5),
            }
            for row in group_rows
        ],
        "prismalake.analysis_loss_histogram": [
            {**row, "bin_low": 0.5, "candidates": 20} for row in group_rows
        ],
        "prismalake.analysis_visibility": [
            {
                **row,
                "matcher": "lsh",
                "pool_candidates": 20,
                "pool_share": 0.5,
                "slots": 10,
                "slot_share": 0.5,
                "visibility_ratio": 1.0,
                "job_share": None,
                "visibility_ratio_vs_jobs": None,
            }
            for row in group_rows
        ],
        "prismalake.analysis_matcher_shift": [
            {
                **row,
                "pool_candidates": 20,
                "in_both": 5,
                "semantic_only": 5,
                "keyword_only": 5,
                "in_neither": 5,
            }
            for row in group_rows
        ],
        "prismalake.analysis_score_range_overlap": [
            {
                "run_id": run_id,
                "matcher": "lsh",
                "rank": 1,
                "jobs": 3,
                "jobs_with_next": 3,
                "overlaps_next": 2,
                "overlaps_rank_1": 3,
            }
        ],
        "prismalake.analysis_experience_by_english": [],
        "prismalake.analysis_suppressed_groups": [
            {"run_id": run_id, "proxy": "category", "proxy_group": "Rare", "is_left_out": False}
        ],
        "prismalake.analysis_stage_timings": [
            {
                "run_id": run_id,
                "stage": "publish",
                "matcher": None,
                "started_at": "2026-12-06T00:00:00+00:00",
                "finished_at": "2026-12-06T00:01:00+00:00",
                "input_snapshot_id": 1,
                "rows_in": 10,
                "rows_out": 10,
                "num_executors": 1,
                "status": "SUCCEEDED",
            }
        ],
    }


def test_write_results_inserts_every_table(config, clean_results):
    clean_results.append("test-analysis-a")
    written = write_results(config, "test-analysis-a", sample_results("test-analysis-a"))
    assert written == 8
    assert count_rows(config, "prismalake.analysis_stage_timings", "test-analysis-a") == 1


def test_rerun_replaces_only_that_runs_rows(config, clean_results):
    clean_results.extend(["test-analysis-a", "test-analysis-b"])
    write_results(config, "test-analysis-a", sample_results("test-analysis-a", ("x", "y")))
    write_results(config, "test-analysis-b", sample_results("test-analysis-b", ("x", "y")))
    write_results(config, "test-analysis-a", sample_results("test-analysis-a", ("x",)))
    assert count_rows(config, "prismalake.analysis_visibility", "test-analysis-a") == 1
    assert count_rows(config, "prismalake.analysis_visibility", "test-analysis-b") == 2


def test_failed_write_keeps_previous_rows(config, clean_results):
    clean_results.append("test-analysis-a")
    write_results(config, "test-analysis-a", sample_results("test-analysis-a", ("x", "y")))
    broken = sample_results("test-analysis-a", ("x",))
    broken["prismalake.analysis_visibility"][0]["visibility_ratio"] = -1.0
    with pytest.raises(ValidationError):
        write_results(config, "test-analysis-a", broken)
    assert count_rows(config, "prismalake.analysis_visibility", "test-analysis-a") == 2


def test_rows_of_another_run_are_rejected(config):
    results = sample_results("test-analysis-a")
    results["prismalake.analysis_visibility"][0]["run_id"] = "other"
    with pytest.raises(ValueError, match="other"):
        write_results(config, "test-analysis-a", results)


def test_missing_table_is_named(config):
    results = sample_results("test-analysis-a")
    del results["prismalake.analysis_matcher_shift"]
    with pytest.raises(ValueError, match="analysis_matcher_shift"):
        write_results(config, "test-analysis-a", results)


def test_every_table_is_written():
    assert set(sample_results("r")) == set(ANALYSIS_TABLES)


def test_failure_midway_rolls_back_the_whole_run(config, clean_results, monkeypatch):
    clean_results.append("test-analysis-a")
    write_results(config, "test-analysis-a", sample_results("test-analysis-a", ("x", "y")))
    insert_rows = results_module._insert_rows

    def fail_on_visibility(connection, config, logical, rows):
        if logical == "prismalake.analysis_visibility":
            connection.execute("SELECT 1/0")
        insert_rows(connection, config, logical, rows)

    monkeypatch.setattr(results_module, "_insert_rows", fail_on_visibility)
    with pytest.raises(psycopg.errors.DivisionByZero):
        write_results(config, "test-analysis-a", sample_results("test-analysis-a", ("x",)))
    assert count_rows(config, "prismalake.analysis_information_loss", "test-analysis-a") == 2
    assert count_rows(config, "prismalake.analysis_visibility", "test-analysis-a") == 2
