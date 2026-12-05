# 1. Publication: staging, lock, audit and digest

- **Status:** Accepted
- **Date:** 2026-12-05
- **Decided by:** Member 3 (Ashley Goluoglu), owner of `stages/publish/`
- **Feature:** publish stage (`stages/publish/`) and the publication digest
  (`common/digest.py`)

## Context

The PLAN requires publish to read the LSH rows of `lake.matches`, write them
through a staging table, and swap them into `prismalake.matches` in one
PostgreSQL transaction. `prismalake.latest_matches` then serves the latest
published run. [docs/run-lifecycle.md](../run-lifecycle.md) §6 fixes the
Write–Audit–Publish sequence and the earlier Member 3 decisions:

- the five-field `prismalake.published_runs` ledger;
- published runs are immutable;
- a retry with the same digest is a no-op, and a different digest under the
  same `run_id` is rejected;
- the latest run is the highest `(published_at, run_id)`.

The run lifecycle left these items open:

- the staging table;
- the publisher lock;
- computing the digest at cluster scale;
- the empty-run policy;
- deletion checks.

This record closes them for the first implementation.

Facts these decisions rest on:

- `prismalake_writer` has `USAGE, CREATE` on schema `prismalake` and
  `SELECT, INSERT, UPDATE, DELETE` on its tables. UPDATE, DELETE and TRUNCATE
  are revoked on `published_runs` only (`infrastructure/init-postgres.sh`).
- An LSH run publishes about 7.1 million rows at 1x (top 50 for each of about
  142K jobs), and more at 10x and 100x.
- `psycopg` 3.2.5 is already pinned, and `common.jdbc.connect` already opens
  role-scoped psycopg connections with the session time zone set to UTC.

## Decisions

### D1. One shared staging table, owned by the publisher

Staged rows go to `prismalake.matches_staging`: the configured name of the
serving table (`table_name(config, "prismalake.matches")`) plus `_staging`, in
the same schema. Publish creates it, if it does not exist, with
`CREATE TABLE IF NOT EXISTS <staging> (LIKE <serving table> INCLUDING
DEFAULTS)`. The app never reads it. Before
staging run r, publish deletes r's staged rows. Inside the swap transaction it
moves r's rows from staging into `prismalake.matches`, then deletes them from
staging.

**Why:**
- The table name is fixed, so no SQL is built from a `run_id`.
- A failed staging write leaves rows only for r, and the next attempt deletes
  them first.
- Because the writer already holds CREATE, this needs no change to the frozen
  contracts (`contracts/postgres.sql`).

**Rejected:** one table per run (`matches_staging_<run_id>`). It needs a
dynamic identifier, and orphaned tables pile up after crashes.

### D2. Publishers serialize on a table lock

The swap transaction starts with `LOCK TABLE prismalake.matches IN SHARE ROW
EXCLUSIVE MODE`. This mode conflicts with itself, so two publishers cannot swap
at once. It does not conflict with `ACCESS SHARE`, so app reads of
`latest_matches` continue. The lock is on the serving table, not the ledger:
PostgreSQL requires UPDATE, DELETE or TRUNCATE for any lock mode stronger than
`ROW EXCLUSIVE`, and the writer has all three revoked on `published_runs`. It
holds UPDATE and DELETE on `prismalake.matches`. Only publishers write to
`prismalake.matches`, so locking it serializes exactly the publishers.

Under the lock, after inserting from staging, the publisher compares the
number of rows inserted with the audited `row_count`. If they differ, it rolls
back and the attempt fails. Staging runs outside the lock, so two overlapping
attempts of the same run (for example an Airflow retry while a stuck attempt
is still running) can delete each other's staged rows. This check stops a
partial run from ever being published under a full `row_count` and digest. After the lock, publish checks the ledger for r
again, inserts the rows, and takes `published_at` from `clock_timestamp()`.

**Why:**
- It needs no agreed magic number.
- Anyone can see who holds it in `pg_locks`, under the serving table's name.
- The lock ends with the transaction, so a crashed publisher cannot leave it
  held.

**Rejected:**
- `pg_advisory_xact_lock(<key>)`. It needs a project-wide key that every
  publisher must agree on, and its holder is less visible.
- Locking `prismalake.published_runs`. The writer is not allowed to: the
  append-only revokes leave it only SELECT and INSERT, which permit nothing
  stronger than `ROW EXCLUSIVE`. Granting more would weaken the append-only
  ledger.

### D3. A run with zero LSH rows fails the audit

If run r has no LSH rows in `lake.matches`, the audit fails:

- nothing reaches PostgreSQL;
- the publish manifest event is `FAILED` with the reason;
- the previous published run stays latest.

**Why:** publishing an empty run would make `latest_matches` empty, which tells
the app that no job has any candidate. At the project's data sizes that is
almost never true. A zero almost always means a fault:

- a mistyped `--run-id`;
- publish ran before `match_lsh` wrote its slice;
- LSH produced no candidate pairs;
- an empty input set from a bad overlay or subset.

The only legitimate zero is "every job or candidate is soft-deleted", which is
not a realistic state for this project. Failing keeps the app serving the last
good run and names the cause.

### D4. Deleted entities: audit against the current raw tables, fail, never filter

Before publishing, publish joins r's LSH rows with the **current** raw tables
(`lake.candidates`, `lake.jobs`). If any match names a soft-deleted entity, or
an entity that does not exist in the raw tables, the audit fails.

Publish never drops or rescores rows:

- dropping rows would leave gaps in the 1–50 ranks;
- scoring belongs to matching (`stages/publish/AGENTS.md`: "do not rebuild
  scoring here").

**Limit:** a deletion made *after* a run is published stays visible until the
next published run. The size of that window is the publication refresh
interval, which belongs to Member 1. This is tracked in
[#31](https://github.com/swati68/PrismaLake/issues/31).

**Why:** the contract says deleted entities never appear in matches. Checking
the current raw state at publication is stricter than checking the snapshots
the match run used, and it needs no snapshot-lineage convention that has not
been agreed yet.

### D5. Audit rules, all run as Spark aggregations

The audit reads the LSH rows of r at one pinned snapshot S of `lake.matches`.
It counts violations of each rule with Spark aggregations, so no rows are
collected to the driver. Every rule must count zero:

1. at least one row (D3);
2. each column present with its contract type;
3. each score in [0, 1] or null, as the contract allows;
4. `rank` in 1–50;
5. `score_low ≤ final_score ≤ score_high`;
6. `(job_id, candidate_id)` and `(job_id, rank)` unique within the run;
7. no soft-deleted or unknown entities (D4).

PostgreSQL constraints check the same rules again at insert time, as a second
guard.

### D6. Publication digest: canonical rows, per-job and per-bucket hashes on executors

`content_sha256` is computed by `common/digest.py`, closing
[#11](https://github.com/swati68/PrismaLake/issues/11).

1. **Canonical row.** A JSON object of the twelve `lake.matches` contract
   columns, encoded as follows:
   - keys sorted, separators `(",", ":")`, `allow_nan=False`;
   - floats in Python's shortest round-trip `repr`;
   - nulls as `null`;
   - `computed_at` as UTC ISO-8601 with microseconds and `+00:00`.

   The bytes are UTF-8. A value of the wrong type (a non-integer rank, a
   non-string ID, a naive timestamp) or a NaN score raises an error rather
   than being converted, so equal content always encodes to equal bytes.
2. **Row hash:** SHA-256 of the canonical row.
3. **Job hash**, computed on executors with one group per `job_id`: SHA-256 of
   the job's row hashes (hex) in `(rank, candidate_id, row hash)` order,
   joined by `"\n"` with no trailing newline. The row hash breaks ties, so
   even rows the audit would reject hash in a fixed order.
4. **Bucket**: the first two hex characters of SHA-256 of the `job_id`
   (UTF-8), so there are at most 256 buckets.
5. **Bucket hash**, computed on executors with one group per bucket: SHA-256
   of the bucket's `"<job_id>:<job hash>"` lines sorted by `job_id`, joined by
   `"\n"`.
6. **Run digest**, computed on the driver: SHA-256 of the
   `"<bucket>:<bucket hash>"` lines of the non-empty buckets, sorted by bucket
   and joined by `"\n"`. An empty run digests to the SHA-256 of zero bytes.

At most 256 short lines (about 25 KB) reach the driver, whatever the size of
the run: the same at 1x, 10x and 100x. A test fails if any collect returns
more than 256 rows.

The functions are `compute_run_digest(frame)` (Spark) and
`compute_run_digest_from_rows(rows)` (pure Python). The pure-Python function produces the same digest from plain rows, for fixtures
and tests. Both paths share the canonical encoding function.

**Why:**
- The digest does not depend on row order or Spark partitioning.
- The driver load is fixed (at most 256 lines). It does not grow with rows
  or jobs.
- Python is the only encoder, so Spark's own JSON and float formatting play no
  part.

**Rejected:**
- Spark `to_json` + `sha2`: its formatting differs from Python's and between
  versions.
- An order-independent XOR of row hashes: duplicate rows cancel out.
- Collecting one line per job to the driver (the first version of this
  decision): about 142K lines at 1x but about 14M at 100x, so the driver load
  grew with the data.

**Follow-up:** the fixture scripts still use their own `payload_digest`. They
switch to `common/digest.py` after draft PR #29 merges, which is tracked in
[#32](https://github.com/swati68/PrismaLake/issues/32). Until then the fixture
ledger's `content_sha256` differs from the publisher's digest of the same rows.
Tests therefore publish under their own `run_id` values and never republish the
fixture run.

### D7. Staging over Spark JDBC, swap over psycopg

The staging write is a Spark JDBC append from the executors, so the rows never
pass through the driver. The swap (D2) is one psycopg transaction opened with
`common.jdbc.connect(config, "serving")`, because Spark JDBC cannot run several
statements in one transaction.

### D8. Manifest event

Publish appends one manifest event through `common.run_logging.log_run` with:

- `stage = 'publish'`;
- `input_snapshot_id = S`;
- `rows_in` = the LSH rows read;
- `rows_out` = the rows inserted into `prismalake.matches`. This is 0 on the
  same-digest no-op path.

A conflicting digest is recorded as a `FAILED` event and then raised, so the
task fails (run-lifecycle §7). If the snapshot lookup itself fails, before
`log_run` starts, no event is written; absence of an event is not success, and
a rerun recovers.

### D9. Implementation details

- **Re-check under the lock.** If the ledger already holds r when the swap
  takes the lock, publish inserts nothing, deletes r's staged rows and
  commits. A same digest ends as the no-op path (`SUCCEEDED`); a different
  digest is rejected (`FAILED`). Committing the staged-row delete leaves
  nothing behind for the next attempt.
- **Audit order.** Rule 2 checks column names and types. Nulls in required
  columns are counted separately (`missing_required_values`), and the score
  and rank rules count nulls where the contract forbids them. When a column is
  missing or has the wrong type, the audit reports only that and skips the
  value rules, which would fail on the wrong type anyway.
- **NaN.** The audit's 0–1 range rule rejects NaN scores; the digest also
  rejects NaN as a second guard.
- **Tests.** Publish tests use fresh `run_id` values and clean up with the
  bootstrap role, which may delete ledger rows. The writer role never can.
  The tests never republish the fixture run, whose ledger digest still uses
  the fixture-script algorithm until #32.
- **`spark-submit` jars.** Until PR #29 merges, which loads configured jars on
  the driver classpath in `common/spark.py`, the stage command needs
  `--jars` with the Iceberg and PostgreSQL jars. See `stages/publish/README.md`.

## Consequences

- The app always sees either the previous run or all of r. An empty, invalid
  or deletion-tainted run never replaces the latest run.
- A crash at any point can be fixed by rerunning publish with the same
  `--run-id` (run-lifecycle §7).
- Recomputing a published run needs a new `run_id`.
- Until #31 is resolved, the report must state that deletions take up to one
  refresh interval plus one run to disappear from serving.
- Until #32 is resolved, the fixture ledger's digest and the publisher's
  digest differ.

## References

- [PLAN](../PLAN.txt) §5 (contracts) and the publication requirements;
  [run lifecycle](../run-lifecycle.md) §6–§7;
  [ASSUMPTIONS](../../contracts/ASSUMPTIONS.md);
  [publish instructions](../../stages/publish/AGENTS.md)
- Issues [#11](https://github.com/swati68/PrismaLake/issues/11),
  [#31](https://github.com/swati68/PrismaLake/issues/31),
  [#32](https://github.com/swati68/PrismaLake/issues/32),
  [#2](https://github.com/swati68/PrismaLake/issues/2) (rerunnable slice writes;
  not needed by publish, which writes only to PostgreSQL and the manifest)
- PostgreSQL 16:
  [explicit locking, table-level lock modes](https://www.postgresql.org/docs/16/explicit-locking.html);
  [`LOCK` privileges](https://www.postgresql.org/docs/16/sql-lock.html);
  [`clock_timestamp()`](https://www.postgresql.org/docs/16/functions-datetime.html);
  [`CREATE TABLE ... LIKE`](https://www.postgresql.org/docs/16/sql-createtable.html)
- Michael Nygard,
  [Documenting architecture decisions](https://cognitect.com/blog/2011/11/15/documenting-architecture-decisions)
