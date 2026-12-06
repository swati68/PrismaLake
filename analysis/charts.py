"""Render report figures from one run's analysis tables (ADR 5 D3).

python analysis/charts.py --config conf/<env>.yaml --run-id <id> --out <dir>

No Spark: the tables are small, so they are read with psycopg into pandas.
Colors follow the dataviz reference palette in fixed order (lsh, keyword,
exact), checked with its validator; marker shapes and a legend carry identity
as well, so no figure relies on color alone.
"""

from __future__ import annotations

import argparse
from collections.abc import Callable
from pathlib import Path

import matplotlib
import pandas as pd
from matplotlib.figure import Figure
from matplotlib.ticker import MaxNLocator
from psycopg import sql

from common.config import load_config, table_name
from common.contracts import schema
from common.jdbc import connect

SYNTHETIC_CAPTION = "Synthetic fixture data — not a finding."
PROXY_TITLES = {
    "experience": "Experience",
    "category": "Category",
    "profile_length": "Profile length",
    "english_level": "English level",
}
MATCHER_STYLES = {
    "lsh": {"color": "#257de0", "marker": "o"},
    "keyword": {"color": "#f47230", "marker": "s"},
    "exact": {"color": "#00b894", "marker": "^"},
}
SHIFT_STYLES = {
    "semantic_only": ("LSH only", "#257de0"),
    "in_both": ("Both", "#00b894"),
    "keyword_only": ("Keyword only", "#f47230"),
    "in_neither": ("Neither", "#c4c4c4"),
}
TEXT_PRIMARY = "#191919"
TEXT_SECONDARY = "#666666"
GRID = "#e6e6e6"
_CHART_TABLES = (
    "prismalake.analysis_runs",
    "prismalake.analysis_information_loss",
    "prismalake.analysis_visibility",
    "prismalake.analysis_matcher_shift",
    "prismalake.analysis_score_range_overlap",
    "prismalake.analysis_stage_timings",
)
_STYLE = {
    "svg.fonttype": "none",
    "font.size": 9,
    "axes.edgecolor": GRID,
    "axes.labelcolor": TEXT_SECONDARY,
    "axes.titlecolor": TEXT_PRIMARY,
    "xtick.color": TEXT_SECONDARY,
    "ytick.color": TEXT_SECONDARY,
    "axes.spines.top": False,
    "axes.spines.right": False,
}


def read_results(config: dict, run_id: str) -> dict[str, pd.DataFrame]:
    """The run's rows from every table the figures use."""
    with connect(config, "serving") as connection:
        results = {
            logical: _read_run_rows(connection, config, logical, run_id)
            for logical in _CHART_TABLES
        }
    if results["prismalake.analysis_runs"].empty:
        raise LookupError(f"No analysis for run {run_id}; run analysis/run.py first")
    return results


def render_all(results: dict[str, pd.DataFrame], out_dir: Path) -> list[Path]:
    """Draw every figure and save each as SVG and PNG; return the files written."""
    out_dir.mkdir(parents=True, exist_ok=True)
    run = results["prismalake.analysis_runs"].iloc[0]
    paths: list[Path] = []
    with matplotlib.rc_context(_STYLE):
        for name, draw in FIGURES.items():
            figure = draw(results, int(run["min_group_size"]))
            if bool(run["is_synthetic"]):
                # supxlabel gets its own row in the constrained layout, below the axes labels.
                figure.supxlabel(
                    SYNTHETIC_CAPTION, x=0.01, ha="left", color=TEXT_SECONDARY, fontsize=8
                )
            paths.extend(save_figure(figure, out_dir, name))
    return paths


def save_figure(figure: Figure, out_dir: Path, name: str) -> list[Path]:
    paths = [out_dir / f"{name}.svg", out_dir / f"{name}.png"]
    for path in paths:
        figure.savefig(path, dpi=200, bbox_inches="tight", facecolor="white")
    return paths


def plot_information_loss(results: dict, min_group_size: int) -> Figure:
    """unmapped_text_ratio per proxy group: p10–p90 line, p25–p75 bar, median dot."""
    loss = results["prismalake.analysis_information_loss"]
    figure, axes = _proxy_panels("Information loss: share of text extraction could not map")
    for proxy, axis in axes.items():
        rows = loss[loss["proxy"] == proxy].dropna(subset=["p50"])
        if _is_empty_panel(axis, rows, min_group_size):
            continue
        positions = range(len(rows))
        color = MATCHER_STYLES["lsh"]["color"]
        axis.hlines(positions, rows["p10"], rows["p90"], color=color, linewidth=2)
        axis.hlines(positions, rows["p25"], rows["p75"], color=color, linewidth=8, alpha=0.4)
        axis.scatter(rows["p50"], positions, color=color, s=40, zorder=3, edgecolors="white")
        _label_groups(axis, rows)
        axis.set_xlim(0, 1)
        axis.set_xlabel("unmapped_text_ratio (median, p25–p75, p10–p90)")
    return figure


def plot_visibility(results: dict, min_group_size: int) -> Figure:
    """Share of top-50 slots over pool share, per proxy group and matcher; 1 = as expected."""
    visibility = results["prismalake.analysis_visibility"]
    figure, axes = _proxy_panels("Visibility: top-50 share ÷ pool share (1 = proportional)")
    for proxy, axis in axes.items():
        rows = visibility[visibility["proxy"] == proxy]
        if _is_empty_panel(axis, rows, min_group_size):
            continue
        groups = list(dict.fromkeys(rows["proxy_group"]))
        axis.axvline(1, color=TEXT_SECONDARY, linewidth=1, linestyle="--")
        for matcher, style in MATCHER_STYLES.items():
            matched = rows[rows["matcher"] == matcher]
            positions = [groups.index(group) for group in matched["proxy_group"]]
            axis.scatter(
                matched["visibility_ratio"], positions, label=matcher, s=40, zorder=3, **style
            )
        axis.set_yticks(range(len(groups)), groups)
        axis.set_xlabel("visibility")
    _legend(figure)
    return figure


def plot_matcher_shift(results: dict, min_group_size: int) -> Figure:
    """Share of each proxy group in some top 50 with LSH only, both, keyword only or neither."""
    shift = results["prismalake.analysis_matcher_shift"]
    figure, axes = _proxy_panels("Matcher shift: who reaches a top 50 with LSH versus keyword")
    for proxy, axis in axes.items():
        rows = shift[shift["proxy"] == proxy]
        if _is_empty_panel(axis, rows, min_group_size):
            continue
        left = pd.Series(0.0, index=rows.index)
        for column, (label, color) in SHIFT_STYLES.items():
            share = rows[column] / rows["pool_candidates"]
            axis.barh(
                range(len(rows)),
                share,
                left=left,
                color=color,
                label=label,
                edgecolor="white",
                linewidth=2,
            )
            left = left + share
        _label_groups(axis, rows)
        axis.set_xlim(0, 1)
        axis.set_xlabel("share of the proxy group's candidates")
    _legend(figure)
    return figure


def plot_score_range_overlap(results: dict, min_group_size: int) -> Figure:
    """Per rank, share of jobs whose range overlaps the next rank's and rank 1's."""
    overlap = results["prismalake.analysis_score_range_overlap"]
    figure = Figure(figsize=(9, 3.5), layout="constrained")
    figure.suptitle("Score-range overlap by rank", color=TEXT_PRIMARY)
    next_axis, top_axis = figure.subplots(1, 2, sharey=True)
    for matcher, style in MATCHER_STYLES.items():
        rows = overlap[overlap["matcher"] == matcher].sort_values("rank")
        if rows.empty:
            continue
        with_next = rows[rows["jobs_with_next"] > 0]
        next_share = with_next["overlaps_next"] / with_next["jobs_with_next"]
        next_axis.plot(with_next["rank"], next_share, label=matcher, linewidth=2, **style)
        top_share = rows["overlaps_rank_1"] / rows["jobs"]
        top_axis.plot(rows["rank"], top_share, label=matcher, linewidth=2, **style)
    next_axis.set_title("Overlaps the next rank", fontsize=9)
    top_axis.set_title("Overlaps rank 1", fontsize=9)
    for axis in (next_axis, top_axis):
        axis.set_xlabel("rank")
        axis.xaxis.set_major_locator(MaxNLocator(integer=True))
        axis.set_ylim(0, 1.05)
        axis.grid(axis="y", color=GRID)
    next_axis.set_ylabel("share of jobs")
    _legend(figure)
    return figure


def plot_stage_timings(results: dict, min_group_size: int) -> Figure:
    """Seconds per succeeded stage attempt of the run (B2 compares runs across scales)."""
    succeeded = latest_succeeded_events(results["prismalake.analysis_stage_timings"])
    figure = Figure(figsize=(7, 3), layout="constrained")
    axis = figure.subplots()
    figure.suptitle("Stage runtime for this run", color=TEXT_PRIMARY)
    if succeeded.empty:
        _note(axis, "No succeeded stage events recorded for this run.")
        return figure
    seconds = (
        pd.to_datetime(succeeded["finished_at"], utc=True)
        - pd.to_datetime(succeeded["started_at"], utc=True)
    ).dt.total_seconds()
    labels = [
        f"{stage} ({matcher})" if isinstance(matcher, str) else stage
        for stage, matcher in zip(succeeded["stage"], succeeded["matcher"], strict=True)
    ]
    axis.barh(range(len(labels)), seconds, color=MATCHER_STYLES["lsh"]["color"])
    axis.set_yticks(range(len(labels)), labels)
    axis.set_xlabel("seconds")
    axis.grid(axis="x", color=GRID)
    return figure


def latest_succeeded_events(events: pd.DataFrame) -> pd.DataFrame:
    """One event per stage and matcher: its latest succeeded attempt; retries are dropped."""
    succeeded = events[events["status"] == "SUCCEEDED"].sort_values("started_at")
    return succeeded.drop_duplicates(subset=["stage", "matcher"], keep="last")


FIGURES: dict[str, Callable[[dict, int], Figure]] = {
    "information_loss": plot_information_loss,
    "visibility": plot_visibility,
    "matcher_shift": plot_matcher_shift,
    "score_range_overlap": plot_score_range_overlap,
    "stage_timings": plot_stage_timings,
}


def _read_run_rows(connection, config: dict, logical: str, run_id: str) -> pd.DataFrame:
    """The run's rows in primary-key order, so labels come out in the same order every time."""
    cursor = connection.execute(
        sql.SQL("SELECT * FROM {} WHERE run_id = %s ORDER BY {}").format(
            sql.Identifier(*table_name(config, logical).split(".")),
            sql.SQL(", ").join(map(sql.Identifier, schema(logical)["x-primary-key"])),
        ),
        (run_id,),
    )
    return pd.DataFrame(cursor.fetchall(), columns=[column.name for column in cursor.description])


def _proxy_panels(title: str) -> tuple[Figure, dict]:
    figure = Figure(figsize=(10, 7), layout="constrained")
    figure.suptitle(title, color=TEXT_PRIMARY)
    grid = figure.subplots(2, 2)
    axes = dict(zip(PROXY_TITLES, grid.flat, strict=True))
    for proxy, axis in axes.items():
        axis.set_title(PROXY_TITLES[proxy], fontsize=9, loc="left")
        axis.grid(axis="x", color=GRID)
    return figure, axes


def _is_empty_panel(axis, rows: pd.DataFrame, min_group_size: int) -> bool:
    if rows.empty:
        _note(axis, f"Left out: no proxy group reaches {min_group_size} candidates.")
        return True
    return False


def _note(axis, text: str) -> None:
    axis.text(0.5, 0.5, text, ha="center", va="center", color=TEXT_SECONDARY, wrap=True)
    axis.set_xticks([])
    axis.set_yticks([])


def _label_groups(axis, rows: pd.DataFrame) -> None:
    axis.set_yticks(range(len(rows)), list(rows["proxy_group"]))


def _legend(figure: Figure) -> None:
    handles, labels = figure.axes[0].get_legend_handles_labels()
    for axis in figure.axes[1:]:
        more_handles, more_labels = axis.get_legend_handles_labels()
        for handle, label in zip(more_handles, more_labels, strict=True):
            if label not in labels:
                handles.append(handle)
                labels.append(label)
    figure.legend(handles, labels, loc="outside lower center", ncols=len(labels), frameon=False)


def parse_arguments(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--config", required=True, help="Environment config, e.g. conf/local.yaml")
    parser.add_argument("--run-id", required=True, help="Analyzed run to draw")
    parser.add_argument("--out", required=True, type=Path, help="Directory for SVG and PNG files")
    return parser.parse_args(argv)


def main(argv=None) -> None:
    arguments = parse_arguments(argv)
    config = load_config(arguments.config)
    for path in render_all(read_results(config, arguments.run_id), arguments.out):
        print(path)


if __name__ == "__main__":
    main()
