"""Report figures from the analysis tables (ADR 5 D3)."""

import pandas as pd
import pytest

from analysis.charts import (
    FIGURES,
    SYNTHETIC_CAPTION,
    latest_succeeded_events,
    read_results,
    render_all,
)
from analysis.results import write_results
from analysis.run import analyze_run

PROXY_GROUPS = [("experience", "junior"), ("category", "qa")]


def hand_built_results(is_synthetic: bool) -> dict[str, pd.DataFrame]:
    groups = pd.DataFrame(PROXY_GROUPS, columns=["proxy", "proxy_group"])
    visibility = pd.concat(
        [groups.assign(matcher=matcher) for matcher in ("lsh", "keyword", "exact")]
    ).assign(visibility_ratio=[0.8, 1.2, 1.0, 1.1, 0.9, 1.0])
    return {
        "prismalake.analysis_runs": pd.DataFrame(
            [{"run_id": "r", "is_synthetic": is_synthetic, "min_group_size": 20}]
        ),
        "prismalake.analysis_information_loss": groups.assign(
            p10=0.1, p25=0.2, p50=0.3, p75=0.4, p90=0.5
        ),
        "prismalake.analysis_visibility": visibility,
        "prismalake.analysis_matcher_shift": groups.assign(
            pool_candidates=40, in_both=10, semantic_only=10, keyword_only=10, in_neither=10
        ),
        "prismalake.analysis_score_range_overlap": pd.DataFrame(
            [
                {
                    "matcher": matcher,
                    "rank": rank,
                    "jobs": 10,
                    "jobs_with_next": 10 if rank < 3 else 0,
                    "overlaps_next": 5,
                    "overlaps_rank_1": 10 - rank,
                }
                for matcher in ("lsh", "keyword")
                for rank in (1, 2, 3)
            ]
        ),
        "prismalake.analysis_stage_timings": pd.DataFrame(
            [
                {
                    "stage": "publish",
                    "matcher": None,
                    "started_at": pd.Timestamp("2026-12-06T00:00:00Z"),
                    "finished_at": pd.Timestamp("2026-12-06T00:01:00Z"),
                    "status": "SUCCEEDED",
                }
            ]
        ),
    }


def test_render_all_writes_svg_and_png_per_figure(tmp_path):
    paths = render_all(hand_built_results(is_synthetic=False), tmp_path)
    assert sorted(path.name for path in paths) == sorted(
        f"{name}.{suffix}" for name in FIGURES for suffix in ("svg", "png")
    )
    assert all(path.stat().st_size > 0 for path in paths)


def test_synthetic_runs_are_labeled(tmp_path):
    render_all(hand_built_results(is_synthetic=True), tmp_path)
    for name in FIGURES:
        assert SYNTHETIC_CAPTION in (tmp_path / f"{name}.svg").read_text()


def test_real_runs_carry_no_synthetic_caption(tmp_path):
    render_all(hand_built_results(is_synthetic=False), tmp_path)
    assert SYNTHETIC_CAPTION not in (tmp_path / "visibility.svg").read_text()


def test_empty_proxy_panel_says_why(tmp_path):
    results = hand_built_results(is_synthetic=False)
    results["prismalake.analysis_visibility"] = results["prismalake.analysis_visibility"].iloc[0:0]
    render_all(results, tmp_path)
    assert (
        "Left out: no proxy group reaches 20 candidates"
        in (tmp_path / "visibility.svg").read_text()
    )


def test_rows_are_read_in_primary_key_order(config, clean_results):
    from test_results import sample_results

    clean_results.append("test-charts-order")
    write_results(config, "test-charts-order", sample_results("test-charts-order", ("y", "x")))
    rows = read_results(config, "test-charts-order")["prismalake.analysis_visibility"]
    assert list(rows["proxy_group"]) == ["x", "y"]


def test_unknown_run_id_names_the_run(config, fixture_lake):
    with pytest.raises(LookupError, match="no-such-run"):
        read_results(config, "no-such-run")


def test_fixture_run_renders_from_postgresql(spark, config, fixture_lake, clean_results, tmp_path):
    from conftest import with_analysis

    clean_results.append("fixture-v1")
    analyze_run(spark, with_analysis(config, min_group_size=1), "fixture-v1")
    paths = render_all(read_results(config, "fixture-v1"), tmp_path)
    assert len(paths) == 2 * len(FIGURES)


def test_stage_timings_keep_the_latest_succeeded_attempt():
    def event(stage, matcher, minute, status="SUCCEEDED"):
        return {
            "stage": stage,
            "matcher": matcher,
            "started_at": pd.Timestamp(f"2026-12-06T00:{minute:02d}:00Z"),
            "finished_at": pd.Timestamp(f"2026-12-06T00:{minute:02d}:30Z"),
            "status": status,
        }

    events = pd.DataFrame(
        [
            event("analyze", None, 1),
            event("analyze", None, 5),
            event("analyze", None, 9, "FAILED"),
            event("match", "lsh", 2),
            event("match", "keyword", 3),
        ]
    )
    latest = latest_succeeded_events(events)
    assert len(latest) == 3
    analyze = latest[latest["stage"] == "analyze"].iloc[0]
    assert analyze["started_at"] == pd.Timestamp("2026-12-06T00:05:00Z")
