# Publish

Copies one run's LSH matches from `lake.matches` into `prismalake.matches` by
Write–Audit–Publish. `prismalake.latest_matches` switches to the run when the
swap commits. The rules come from
[ADR 1: Publication](../../docs/decisions/0001-publication.md) and
[run lifecycle §6–§7](../../docs/run-lifecycle.md).

## Run

```sh
spark-submit stages/publish/run.py --config conf/<env>.yaml --run-id <id>
```

Locally, inside the `spark` container (where `PYTHONPATH=/workspace`):

```sh
docker compose exec -T spark spark-submit stages/publish/run.py \
  --config conf/local.yaml --run-id <id>
```

On success it prints one JSON line: `decision` (`publish` or
`already_published`), `input_snapshot_id`, `rows_in`, `rows_out` and
`content_sha256`. It exits non-zero when the audit fails or the run is
already published with a different digest.

## Steps

1. Pin snapshot S of `lake.matches` and read the rows of the run with
   `matcher = 'lsh'`.
2. Audit them with Spark aggregations (`core.audit_matches`). Every rule must
   count zero: rows present, contract columns and types, required values,
   scores in 0–1, rank in 1–50, `score_low ≤ final_score ≤ score_high`, unique
   `(job_id, candidate_id)` and `(job_id, rank)`, and no soft-deleted or
   unknown candidate or job in the current raw tables.
3. Compute the digest with `common.digest.compute_payload_digest`.
4. Check the ledger `prismalake.published_runs`: absent continues, the same
   digest is a no-op, a different digest is rejected.
5. Delete the run's leftover rows from `prismalake.matches_staging` (created
   if missing), then append the rows there over Spark JDBC.
6. In one transaction as `prismalake_writer`: `LOCK TABLE prismalake.matches
   IN SHARE ROW EXCLUSIVE MODE`, check the ledger again, insert the staged
   rows, check that the inserted count equals the audited count, insert the
   ledger row with `clock_timestamp()`, delete the staged rows, commit.
7. Append one `publish` manifest event (`input_snapshot_id = S`, `rows_in`,
   `rows_out`; `rows_out = 0` on the no-op path).

## Files

| File | Holds |
| --- | --- |
| `core.py` | Pure rules: the LSH slice, audit rules, the ledger decision, errors |
| `serving.py` | PostgreSQL I/O: staging, the locked swap, ledger reads |
| `run.py` | The entry point and the step order |
| `tests/` | Audit rules on small frames, and the stage against the local stack |

## Tests

They need the local stack and write to the local lake and PostgreSQL. Each test
uses a fresh `test-publish-*` run ID and deletes its rows afterwards. The
fixture run `fixture-v1` is never republished: its ledger digest predates
`common/digest.py` (#32).

```sh
docker compose exec -T spark pl-python -m scripts.run_module_tests
```
