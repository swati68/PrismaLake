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
DEFAULTS)`. If `information_schema.columns` shows no `attempt_id` column (a
staging table created before this column), it runs `ALTER TABLE <staging> ADD
COLUMN IF NOT EXISTS attempt_id text`. The publisher created the table, so it
owns it and may alter it. The ALTER runs only when needed because it locks
staging exclusively, which would make each new attempt wait for every running
staging write and swap. The app never reads it.

Each attempt of run r draws a new `attempt_id` (`uuid.uuid4().hex`) and stages
its rows with that `attempt_id` in every row. Nothing is deleted before
staging. Inside the swap transaction, under the lock (D2), the attempt:

- on PUBLISH, moves only its own rows (`WHERE run_id = r AND attempt_id = a`)
  into `prismalake.matches` and writes the ledger row;
- whatever the decision (PUBLISH, ALREADY_PUBLISHED, CONFLICTING_DIGEST),
  then deletes **every** staged row of r. Once r is in the ledger no attempt
  can publish it again, so rows left by other, stuck or crashed attempts are
  garbage.

If staging or the swap raises, for example a `StagedRowCountError` that rolls
back the swap, publish deletes its own attempt's rows on a new connection and
re-raises the original error.

**Why:**
- The table name is fixed, so no SQL is built from a `run_id` or `attempt_id`;
  both are parameters.
- Overlapping attempts of the same run cannot see or delete each other's rows,
  so one attempt can never publish another's rows under its own digest.
- Because the writer already holds CREATE, this needs no change to the frozen
  contracts (`contracts/postgres.sql`).

**Cost:** an attempt that crashes before its cleanup leaves its rows in
staging. The next swap of the same run that reaches the lock deletes them,
whatever its decision. Only a run that is never published keeps them; they
are invisible to the app.

**Rejected:**
- One table per run (`matches_staging_<run_id>`). It needs a dynamic
  identifier, and orphaned tables pile up after crashes. Tagging rows in one
  shared table gives the same isolation without either problem.
- Deleting r's staged rows before staging, as the first version did. Outside
  the lock that delete can remove the rows of an attempt that is still running.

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
back and the attempt fails. Staging runs outside the lock, but two overlapping
attempts of the same run (for example an Airflow retry while a stuck attempt
is still running) cannot see or delete each other's staged rows: each swaps
only rows with its own `attempt_id` (D1). The count check remains as a guard
against a partial or duplicated Spark JDBC write, so such a write is never
published under a full `row_count` and digest. After the lock, publish checks
the ledger for r again, inserts the rows, and takes `published_at` from
`clock_timestamp()`.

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

### D6. Publication digest: count and sums of row-hash words on executors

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
2. **Row hash:** SHA-256 of the canonical row, computed on executors with
   `mapInArrow`, one Arrow batch at a time.
3. **Eight words:** the row hash's 32 bytes read as eight big-endian unsigned
   32-bit integers, `w_i = int.from_bytes(d[4*i:4*i+4], "big")`, i = 0…7.
4. **One aggregation:** a DataFrame `.agg` of `count(*)` and the eight
   `DECIMAL(38,0)` sums of `w_0` … `w_7`. Spark runs it as a partial
   aggregate in every task, an `Exchange SinglePartition` that moves only
   those partial results, and the final aggregate in one executor task.
5. **Run digest**, computed on the driver:
   `sha256(f"{count}:{s0}:{s1}:{s2}:{s3}:{s4}:{s5}:{s6}:{s7}".encode("ascii")).hexdigest()`,
   with each sum as a base-10 integer without leading zeros. An empty run
   uses the same formula with count and sums 0; `EMPTY_RUN_DIGEST` is that
   value. Spark's `sum` over no rows returns NULL, so the code coalesces it
   to 0.

**Driver load:** one row of nine numbers, the same at 1x, 10x and 100x.
`tests/integration/test_digest_spark.py` fails if the digest collects more
than one row, or if its plan has any exchange other than
`Exchange SinglePartition`.

The functions are `compute_run_digest(frame)` (Spark) and
`compute_run_digest_from_rows(rows)` (pure Python). The pure-Python function
produces the same digest from plain rows, for fixtures and tests. Both paths
share the canonical encoding and the word split.

**Why:**
- No row moves between machines: no shuffle, no sort, no `GROUP BY`.
- The partial result (a count and eight sums, combined by addition, identity
  all zeros) is a commutative monoid, so any partitioning and any row order
  give the same result.
- The arithmetic is exact: each word is below 2^32, so `DECIMAL(38,0)` sums
  stay exact up to about 10^38 / 2^32, or 2.3 × 10^28 rows.
- A duplicated row changes the count and the sums, so it is detected.
- Python is the only encoder, so Spark's own JSON and float formatting play no
  part.

[How publish works §4.4–§4.5](../how-publish-works.md#44-where-the-partial-results-go)
shows the physical plan and the systems that use the same design.

**Rejected:**
- Spark `to_json` + `sha2`: its formatting differs from Python's and between
  versions.
- An order-independent XOR of row hashes: duplicate rows cancel out.
- Collecting one line per job to the driver (the first version of this
  decision): about 142K lines at 1x but about 14M at 100x, so the driver load
  grew with the data.
- Bucketed per-job/per-bucket hashes (second version): two full shuffles and
  a sort per job, only to fix row order.
- Folding the sums into the audit's aggregation: saves one linear read, but
  couples `common/digest.py` to the publish audit; revisit if B2 shows the
  extra read matters.

**Limits:** the digest is unkeyed, so it detects accidental change but is not
built against an attacker. LtHash is the upgrade path
([how publish works §7](../how-publish-works.md#7-limits)).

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
- [How publish works](../how-publish-works.md) §4–§7 (digest design, scaling
  and sources); J. Lin, *Monoidify! Monoids as a Design Principle for
  Efficient MapReduce Algorithms*, 2013,
  [arXiv:1304.7544](https://arxiv.org/abs/1304.7544)
- Michael Nygard,
  [Documenting architecture decisions](https://cognitect.com/blog/2011/11/15/documenting-architecture-decisions)
