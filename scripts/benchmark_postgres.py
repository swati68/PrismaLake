"""Measure exact pgvector top-50 (B1) or latest_matches query latency (B5)."""

import argparse
import hashlib
import itertools
import json
import math
from pathlib import Path
from statistics import median
from time import perf_counter_ns

from psycopg import sql

from common.config import load_config, table_name
from common.jdbc import connect
from scripts.benchmark_results import write_result

B1_PLAN_SIZES = (1000, 10000, 100000, None)


def vector_literal(values, dimensions):
    if (
        not isinstance(values, list)
        or len(values) != dimensions
        or any(type(value) not in (float, int) or not math.isfinite(value) for value in values)
        or not math.isclose(math.hypot(*values), 1, rel_tol=1e-6)
    ):
        raise ValueError(f"Expected a finite normalized {dimensions}-dimension embedding")
    return json.dumps(values, separators=(",", ":"), allow_nan=False)


def read_vectors(path, dimensions):
    with path.open(encoding="utf-8") as stream:
        for line in stream:
            row = json.loads(line)
            key = row["id"]
            if not isinstance(key, str) or not key.strip() or "\x00" in key:
                raise ValueError("Vector input requires a nonempty text id")
            yield key, vector_literal(row["embedding"], dimensions)


def pgvector_query(namespace, dimensions):
    vector_type = sql.Identifier(namespace, "vector")
    distance = sql.SQL("embedding OPERATOR({}.<=>) %s::{}({})").format(
        sql.Identifier(namespace), vector_type, sql.Literal(dimensions)
    )
    return sql.SQL(
        "SELECT id, {} AS distance FROM pg_temp.b1_vectors "
        'ORDER BY distance, id COLLATE "C" LIMIT 50'
    ).format(distance)


def sort_observations(plan):
    if "Sort Space Used" in plan:
        yield {
            "method": plan["Sort Method"],
            "space_type": plan["Sort Space Type"],
            "space_kib": plan["Sort Space Used"],
        }
    for child in plan.get("Plans", []):
        yield from sort_observations(child)


def serving_plan_nodes(plan):
    """Retain plan evidence without exposing the job ID in index/filter predicates."""
    fields = ("Node Type", "Index Name", "Actual Rows", "Shared Hit Blocks", "Shared Read Blocks")
    yield {field: plan[field] for field in fields if field in plan}
    for child in plan.get("Plans", []):
        yield from serving_plan_nodes(child)


def b1(
    connection,
    dimensions,
    sizes,
    vectors,
    query,
    repeats,
    warmup,
    *,
    expected_full=None,
):
    extension = connection.execute(
        "SELECT nspname, extversion FROM pg_extension AS e "
        "JOIN pg_namespace AS n ON e.extnamespace = n.oid WHERE extname = 'vector'"
    ).fetchone()
    if extension is None:
        raise ValueError("B1 requires pgvector installed on the target database")
    namespace, version = extension
    connection.execute(
        sql.SQL(
            "CREATE TEMP TABLE b1_vectors (id text PRIMARY KEY, embedding {}({}) NOT NULL)"
        ).format(sql.Identifier(namespace, "vector"), sql.Literal(dimensions))
    )
    statement = pgvector_query(namespace, dimensions)
    explain = sql.SQL("EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) ") + statement
    measurements = []
    cases = []
    for size in sizes:
        connection.execute("TRUNCATE pg_temp.b1_vectors")
        count = 0
        with (
            connection.cursor() as cursor,
            cursor.copy("COPY pg_temp.b1_vectors (id, embedding) FROM STDIN") as copy,
        ):
            for record in itertools.islice(vectors(), size):
                copy.write_row(record)
                count += 1
        case = {
            "requested_candidates": size if size is not None else "full",
            "candidate_rows": count,
        }
        expected = size if size is not None else expected_full
        if count == 0 or (expected is not None and count != expected):
            cases.append({**case, "status": "insufficient_input"})
            continue
        connection.execute("ANALYZE pg_temp.b1_vectors")
        for _ in range(warmup):
            connection.execute(statement, (query,)).fetchall()
        for iteration in range(1, repeats + 1):
            [observed] = connection.execute(explain, (query,)).fetchone()[0]
            plan = observed["Plan"]
            if plan["Actual Rows"] != min(count, 50):
                raise RuntimeError("B1 returned an unexpected top-50 row count")
            measurements.append(
                {
                    **case,
                    "iteration": iteration,
                    "execution_ms": observed["Execution Time"],
                    "planning_ms": observed["Planning Time"],
                    "result_rows": plan["Actual Rows"],
                    "sort": list(sort_observations(plan)),
                    "shared_hit_blocks": plan.get("Shared Hit Blocks"),
                    "local_hit_blocks": plan.get("Local Hit Blocks"),
                    "temp_written_blocks": plan.get("Temp Written Blocks"),
                }
            )
        cases.append({**case, "status": "measured"})
    return {"pgvector_version": version, "cases": cases, "measurements": measurements}


def b5(connection, config, jobs, job_ids, repeats, warmup, *, expected_run_id=None):
    connection.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
    view = sql.Identifier(*table_name(config, "prismalake.latest_matches").split("."))
    if expected_run_id is not None:
        latest = connection.execute(sql.SQL("SELECT run_id FROM {} LIMIT 1").format(view))
        if latest.fetchone() != (expected_run_id,):
            raise ValueError("latest_matches does not expose the expected published run ID")
    if not job_ids:
        job_ids = [
            row[0]
            for row in connection.execute(
                sql.SQL("SELECT DISTINCT job_id FROM {} ORDER BY job_id LIMIT %s").format(view),
                (jobs,),
            )
        ]
    statement = sql.SQL(
        "SELECT job_id, candidate_id, final_score, score_low, score_high, rank, run_id "
        "FROM {} WHERE job_id = %s ORDER BY rank LIMIT 50"
    ).format(view)
    measurements = []
    published_runs = set()
    for job_id in job_ids:
        query_key = hashlib.sha256(job_id.encode()).hexdigest()
        for iteration in range(1 - warmup, repeats + 1):
            started = perf_counter_ns()
            rows = connection.execute(statement, (job_id,)).fetchall()
            elapsed = (perf_counter_ns() - started) / 1_000_000
            published_runs.update(row[-1] for row in rows)
            if iteration > 0:
                measurements.append(
                    {
                        "job_id_sha256": query_key,
                        "iteration": iteration,
                        "client_ms": elapsed,
                        "result_rows": len(rows),
                    }
                )
    if len(published_runs) > 1:
        raise RuntimeError("latest_matches exposed multiple published run IDs")
    hits = sorted(row["client_ms"] for row in measurements if row["result_rows"])
    published_run_id = next(iter(published_runs), None)
    row_count = None
    representative_plan = None
    if published_run_id is not None:
        ledger = sql.Identifier(*table_name(config, "prismalake.published_runs").split("."))
        (row_count,) = connection.execute(
            sql.SQL("SELECT row_count FROM {} WHERE run_id = %s").format(ledger),
            (published_run_id,),
        ).fetchone()
        hit = next(row["job_id_sha256"] for row in measurements if row["result_rows"])
        job_id = next(
            value for value in job_ids if hashlib.sha256(value.encode()).hexdigest() == hit
        )
        explain = sql.SQL("EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) ") + statement
        plan = connection.execute(explain, (job_id,)).fetchone()[0][0]
        representative_plan = {
            "execution_ms": plan["Execution Time"],
            "nodes": list(serving_plan_nodes(plan["Plan"])),
        }
    return {
        "published_run_id": published_run_id,
        "published_row_count": row_count,
        "queries_with_rows": len(hits),
        "median_hit_ms": median(hits) if hits else None,
        "p95_hit_ms": hits[math.ceil(len(hits) * 0.95) - 1] if hits else None,
        "p99_hit_ms": hits[math.ceil(len(hits) * 0.99) - 1] if hits else None,
        "representative_plan": representative_plan,
        "measurements": measurements,
    }


def candidate_size(value):
    if value == "full":
        return None
    size = int(value)
    if size < 1:
        raise argparse.ArgumentTypeError("Candidate size must be positive")
    return size


def main():
    parser = argparse.ArgumentParser(description=__doc__, fromfile_prefix_chars="@")
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--dataset", required=True)
    parser.add_argument(
        "--data-kind",
        choices=("real", "real-sample", "synthetic", "fixture"),
        required=True,
    )
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--warmup", type=int, default=1)
    commands = parser.add_subparsers(dest="benchmark", required=True)
    exact = commands.add_parser("b1")
    exact.add_argument("--vectors", type=Path, required=True, help="JSONL with id and embedding")
    exact.add_argument("--query-vector", type=Path, required=True, help="JSON array")
    exact.add_argument("--sizes", nargs="+", type=candidate_size, default=B1_PLAN_SIZES)
    exact.add_argument(
        "--embedding-model", required=True, help="Model/revision for supplied embeddings"
    )
    exact.add_argument("--expected-full-candidates", type=int, help="Known full input count")
    serving = commands.add_parser("b5")
    serving.add_argument("--jobs", type=int, default=10)
    serving.add_argument("--job-id", action="append", default=[])
    serving.add_argument(
        "--expected-published-run-id", help="Pinned serving run visible in the view"
    )
    args = parser.parse_args()
    if args.repeats < 1 or args.warmup < 0:
        parser.error("Repeats must be positive and warmup nonnegative")
    if args.output.exists():
        parser.error("Result file already exists")
    config = load_config(args.config)
    dimensions = config["features"]["embedding_dimensions"]
    if args.benchmark == "b1":
        if args.expected_full_candidates is not None and args.expected_full_candidates < 1:
            parser.error("--expected-full-candidates must be positive")
        if (
            args.data_kind == "real"
            and None in args.sizes
            and args.expected_full_candidates is None
        ):
            parser.error("A full real B1 case requires --expected-full-candidates")
        query = vector_literal(json.loads(args.query_vector.read_text()), dimensions)

        def records():
            return read_vectors(args.vectors, dimensions)

        role = "bootstrap" if config["environment"] == "local" else "source"
        with connect(config, role) as connection:
            result = b1(
                connection,
                dimensions,
                args.sizes,
                records,
                query,
                args.repeats,
                args.warmup,
                expected_full=args.expected_full_candidates,
            )
            result["work_mem"] = connection.execute("SHOW work_mem").fetchone()[0]
            result["server_version"] = connection.execute("SHOW server_version").fetchone()[0]
        status = (
            "measured"
            if all(case["status"] == "measured" for case in result["cases"])
            else "partial"
            if result["measurements"]
            else "blocked"
        )
        result["embedding_model"] = args.embedding_model
        result["query_sha256"] = hashlib.sha256(query.encode()).hexdigest()
        result["dimensions"] = dimensions
        result["expected_full_candidates"] = args.expected_full_candidates
        with args.vectors.open("rb") as stream:
            result["vectors_sha256"] = hashlib.file_digest(stream, "sha256").hexdigest()
    else:
        if args.jobs < 1:
            parser.error("--jobs must be positive")
        if args.data_kind in {"real", "real-sample"} and not args.expected_published_run_id:
            parser.error("A real B5 case requires --expected-published-run-id")
        with connect(config, "serving") as connection:
            result = b5(
                connection,
                config,
                args.jobs,
                args.job_id,
                args.repeats,
                args.warmup,
                expected_run_id=args.expected_published_run_id,
            )
            result["server_version"] = connection.execute("SHOW server_version").fetchone()[0]
        status = "measured" if result["queries_with_rows"] else "blocked"
        if result["published_run_id"] == "fixture-v1":
            args.data_kind = "fixture"
        result["expected_published_run_id"] = args.expected_published_run_id
    write_result(
        args.output,
        args.benchmark.upper(),
        status,
        config,
        args.dataset,
        args.data_kind,
        comparison_eligible=(
            status == "measured"
            and args.data_kind == "real"
            and (args.benchmark != "b1" or set(B1_PLAN_SIZES).issubset(args.sizes))
        ),
        repeats=args.repeats,
        warmup=args.warmup,
        **result,
    )
    return int(status == "blocked")


if __name__ == "__main__":
    raise SystemExit(main())
