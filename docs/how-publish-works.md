# How publish works

This document explains what the publish stage does, why it computes a digest,
where data moves at each step, and how each step scales with data size. It is
written for the team and for the report. The binding rules are in
[ADR 1: Publication](decisions/0001-publication.md) and
[run lifecycle §6–§7](run-lifecycle.md); the operational command is in
[stages/publish/README.md](../stages/publish/README.md).

> **Status, 2026-12-05.** Sections 1–4 describe the implemented stage,
> including the sum-based digest recorded in ADR 1 D6. Section 6.1 reports
> laptop measurements of the prototype of that digest and of its
> implementation. Every other performance figure is an **estimate** until it
> is measured on Dataproc (section 6).

## 1. Purpose

Publish copies one run's LSH matches from the lake (`lake.matches`, Iceberg)
into PostgreSQL (`prismalake.matches`). It then makes them visible to the
application through `prismalake.latest_matches`. The application sees either
the previous run or all of the new run, never part of it.

Publish must be safe to rerun. It runs more than once for the same run in
ordinary situations:

- Airflow retries the task;
- someone reruns it by hand;
- it crashed after PostgreSQL committed but before the manifest event was
  written.

## 2. Why publish computes a digest

When publish starts for run `r` and finds `r` already in the ledger
(`prismalake.published_runs`), it must decide which of two situations it is
in:

| Situation | What publish does |
| --- | --- |
| The rows are the same as the published ones: a harmless retry | Nothing; it reports success (`rows_out = 0`) |
| The rows differ under the same `run_id`: something upstream changed | It refuses, because published runs are immutable |

Deciding this means comparing about 7.1 million lake rows (top 50 for each of
about 142K jobs, at 1x) with the rows already published. Reading both sides in
full on every retry would be expensive. Publish instead computes a
**digest** (`content_sha256`): a 64-character SHA-256 hash of the
run's content. If any value in any row changes, the digest changes. The
digest is stored in the ledger when the run is published. A retry recomputes
it from the lake and compares two 64-character strings.

The ledger row also gives the report its lineage: it records which content
was published for each run, from which lake snapshot, and how many rows.

## 3. The flow

```mermaid
flowchart TD
    L["lake.matches (Iceberg)<br/>run r, matcher = lsh<br/>about 7.1M rows at 1x"]
    A["1. Audit<br/>executors count rule violations"]
    D["2. Digest<br/>executors hash their rows"]
    C{"3. Ledger check<br/>is r already published?"}
    S["4. Stage<br/>executors write rows, tagged with a new attempt_id,<br/>to prismalake.matches_staging (JDBC)"]
    W["5. Swap: one PostgreSQL transaction<br/>lock, re-check, move this attempt's rows,<br/>check count, insert ledger row"]
    M["6. Manifest event<br/>SUCCEEDED or FAILED"]
    X["Stop: nothing reaches PostgreSQL"]
    N["No-op: nothing written"]
    R["Reject: published runs are immutable"]

    L --> A
    A -- "any violation" --> X
    A -- "all counts zero" --> D
    D --> C
    C -- "same digest" --> N
    C -- "different digest" --> R
    C -- "absent" --> S
    S --> W
    W --> M
    N --> M
    R --> M
    X --> M
```

What each step moves, and to where:

| Step | Who does the work | What reaches the driver | What reaches PostgreSQL |
| --- | --- | --- | --- |
| 1. Audit | Executors, one Spark aggregation | About a dozen violation counts | Nothing |
| 2. Digest | Executors, one Spark aggregation | One row of nine numbers (section 4) | Nothing |
| 3. Ledger check | Driver, one indexed query | One ledger row or none | A `SELECT` by `run_id` |
| 4. Stage | Executors, Spark JDBC, in parallel | Nothing | The run's rows, written by the executors, each tagged with this attempt's `attempt_id` |
| 5. Swap | PostgreSQL, one transaction sent by the driver | Two row counts | This attempt's rows moved from staging to `prismalake.matches` by `INSERT … SELECT` inside PostgreSQL, plus one ledger row; then the run's staged rows are deleted |
| 6. Manifest | Driver, through `log_run` | Nothing | Nothing (one Iceberg row) |

The driver never holds match rows. It holds counts, one ledger row, and the
64-character digest.

The ledger row has exactly five fields: `run_id`, `published_at`,
`input_snapshot_id`, `row_count` and `content_sha256`.

## 4. The digest, step by step

### 4.1 Row hash, on the executors

For every row, the executor encodes the twelve `lake.matches` contract columns
canonically and hashes the bytes with SHA-256 (ADR 1 D6 step 1 and 2):

- JSON, keys sorted, compact separators, NaN forbidden;
- floats in Python's shortest round-trip form;
- `computed_at` as UTC ISO-8601 with microseconds.

Every executor encodes the same row to the same bytes, so the same row always
gets the same 256-bit hash. This runs with `mapInArrow`, one Arrow batch at a
time, inside the partition that already holds the row. No row moves between
machines.

### 4.2 Partial results, on the executors

The executor splits each 256-bit row hash into eight 32-bit numbers. For its
partition it keeps nine running values:

- the row count;
- the sum of word 0, the sum of word 1, …, the sum of word 7.

These nine numbers are the **partial result** of one partition.

### 4.3 Combining, then the driver

The digest must describe the whole run, but each partition sees only its
own rows. Spark combines the partial results by adding them: count with
count, sum of word 0 with sum of word 0, and so on. Adding the sums of
partition A and partition B gives exactly the sums over A and B together.
Addition is commutative and associative, so the result is the same whatever
the partitioning, row order or task scheduling. This is why no sorting and no
shuffle of rows is needed.

The driver receives one row: the total count and the eight total sums. It
hashes those nine numbers into the 64-character `content_sha256`.

The sums use an exact type (`DECIMAL(38,0)`), so they never overflow: each
word is below 2^32, and 10^38 / 2^32 is about 2.3 × 10^28 rows.

The digest runs its own aggregation, separate from the audit's, so steps 1
and 2 each read the run once. ADR 1 D6 records why: folding the sums into the
audit would save one read but couple `common/digest.py` to the publish audit.

### 4.4 Where the partial results go

The partial results never reach the driver. A DataFrame aggregation without
`GROUP BY` runs in three steps. The physical plan below was printed with
`explain()` in the local Spark 3.5.5 container, and it is abridged:

```text
HashAggregate  keys=[]  functions=[count(1), sum(w0) … sum(w7)]           3. final merge, one task
+- Exchange SinglePartition, ENSURE_REQUIREMENTS                          2. move partial results
   +- HashAggregate  keys=[]  functions=[partial_count(1), partial_sum(w0) … ]  1. one per task
      +- MapInPandas  _hash_batches(...)                                  row hashes
```

1. **Partial aggregate, in every task.** Each task adds its own rows into one
   partial result of nine numbers, on the executor that holds the partition.
2. **`Exchange SinglePartition`.** Spark sends only those small partial
   results, never the rows, to one task. Spark's `EnsureRequirements` rule
   inserts this exchange because a final aggregate without grouping keys
   requires all its input in one partition.
3. **Final aggregate, in one task on an executor.** That task adds the partial
   results together. The driver receives the one result row.

The risk is the older RDD API, not DataFrames. `RDD.aggregate`, `fold` and
`reduce` send every partition's partial result to the driver, which merges
them one after another. Spark's own issue tracker describes this as a driver
bottleneck: [SPARK-36419](https://issues.apache.org/jira/browse/SPARK-36419)
moved the last merge of `treeAggregate` off the driver in Spark 3.3, and
[Cloudera's tuning guide](https://docs.cloudera.com/cdp-private-cloud-base/7.1.8/tuning-spark/topics/spark-admin-when-to-add-a-shuffle-transformation.html)
warns that this merge "can quickly become bottlenecked on a single thread in
the driver". **Rule for this code:** compute the digest with a DataFrame
`.agg(...)`, never with an RDD `reduce`, `fold` or `aggregate`, and never with
`collect` on the hashed rows.

### 4.5 How other systems solve the same problem

Established systems use the same design as this digest: hash each row,
combine the hashes with an operation in which order does not matter, and
return one value.

| System | Method | What it shows |
| --- | --- | --- |
| [Snowflake `HASH_AGG`](https://docs.snowflake.com/en/sql-reference/functions/hash_agg) | Aggregate hash of whole tables, without sorting | The same result in any row order; duplicate rows count; documented as faster than comparing sorted lists |
| [Trino `checksum()`](https://trino.io/docs/current/functions/aggregate.html) | "Order-insensitive checksum" aggregate function | A built-in aggregate for exactly this job |
| [data-diff (Datafold)](https://data-diff.readthedocs.io/en/latest/technical-explanation.html) | `count(*)` plus the sum of an MD5-derived integer per row | The same "count plus sums" shape as ours; it runs inside the database, so only aggregate values cross the network |
| [Lin 2013, *Monoidify!*](https://arxiv.org/abs/1304.7544) | MapReduce design principle | If the partial result is a monoid, map-side combining is always correct |

The last row is the theoretical basis. A **monoid** is a set of values with an
associative way to combine two of them and an identity value. The digest's
partial result (a count and eight sums, combined by addition, identity all
zeros) is a commutative monoid. That is why Spark may combine it on each
executor before anything moves, and why the result is the same on any machine,
with any number of executors and any partitioning.

### 4.6 Why not the earlier or simpler designs

| Design | Rows shuffled between machines | Reaches the driver | Problem |
| --- | --- | --- | --- |
| Collect all rows, sort, hash (fixture helper) | All, to the driver | All rows | Exhausts driver memory at scale |
| One line per job (first version of ADR 1 D6) | All rows, grouped by job | About 142K lines at 1x, 14M at 100x | Driver load grows with the data |
| Bucketed (replaced 2026-12-05) | All rows twice: by job, then by bucket | At most 256 lines | Two full shuffles and a sort per job, only to get a fixed row order |
| **Sum-based (implemented)** | **None** | **One row of nine numbers** | Detects accidental change; not built to resist a deliberate attacker (section 7) |
| XOR of row hashes | None | One value | Two identical rows cancel out, so a duplicated row is not detected |

## 5. How each step scales with data size

N is the number of rows published for one run, E the number of executor
cores, P the number of partitions Spark reads. Iceberg splits files into read
tasks of a fixed target size, so P grows in proportion to N and each task
holds a bounded number of rows.

| Step | Work | Time | Memory per executor task | Driver load |
| --- | --- | --- | --- | --- |
| Audit | One pass, aggregation | O(N / E) | One Arrow batch or row group, independent of N | About a dozen numbers, independent of N |
| Row hash | One SHA-256 per row | O(N / E) | One Arrow batch (default 10,000 rows), independent of N | None |
| Partial results | Nine additions per row | O(N / E) | Nine numbers | None |
| Combine | P partial results of nine numbers | O(P), tiny | Nine numbers | One row of nine numbers, independent of N |
| Stage (JDBC) | One insert per row, in parallel per partition | O(N / E), bounded by PostgreSQL write speed | One JDBC batch | None |
| Swap | `INSERT … SELECT` of N rows inside PostgreSQL | O(N) on the PostgreSQL server | Not Spark | Two counts |

What this means:

- **The driver load does not grow with the data.** At 1x, 10x and 100x the
  driver receives the same one row of nine numbers for the digest and the
  same dozen counts for the audit.
- **Executor memory does not grow with the data.** Each task holds one batch
  and nine running numbers. More data means more tasks, not bigger tasks.
- **Spark time grows linearly with the data and shrinks with more cores.**
  Doubling N doubles the work; doubling E halves the time, until the cluster
  or PostgreSQL becomes the limit.
- **The same code gives the same digest on any machine.** A laptop with
  `local[2]` and a Dataproc cluster with 8 executors compute identical sums,
  because addition does not depend on how the rows are split.
- **The final merge task stays small.** It receives P partial results. In
  Spark's plan each one is 17 fields (the count, and a sum plus an
  "is empty" flag for each of the eight words), about 200 bytes. At about
  1,000 partitions (100x) that is roughly 200 KB for one task.
- **The one driver cost that grows is scheduling.** The driver schedules P
  tasks. Every Spark job that reads the run pays this cost, so the digest adds
  nothing to it. Published measurements put the Spark scheduler at about
  1,500 task launches per second
  ([Gittens et al. 2016, citing Ousterhout et al.](https://arxiv.org/pdf/1607.01335)),
  and [AWS's Glue tuning guide](https://docs.aws.amazon.com/prescriptive-guidance/latest/tuning-aws-glue-for-apache-spark/parallelize-tasks.html)
  warns that an excessive number of partitions loads the driver. Iceberg's read
  split size (about 128 MB per task) keeps P proportional to the data size.
- **A further step exists if ever needed.** If P reached hundreds of
  thousands, a two-level merge (`treeAggregate`-style: combine groups of
  partial results first, then the groups) would spread the final merge.
  PrismaLake's 100x scale is far below that.
- **No overflow, no floating-point drift.** The sums are exact
  `DECIMAL(38,0)`, not floating point, so they cannot overflow before about
  2.3 × 10^28 rows, and every machine gets the same digits.

Rough sizes (estimates, to be measured):

| Scale | Rows N | Partial results moved (P × about 200 bytes) | Reaches the driver |
| --- | --- | --- | --- |
| 1x | about 7.1M | tens of partitions, a few KB | one row of nine numbers |
| 10x | about 71M | hundreds of partitions, tens of KB | one row of nine numbers |
| 100x | about 710M | about a thousand partitions, about 200 KB | one row of nine numbers |

The part that does grow with N outside Spark is PostgreSQL: staging and the
swap write every published row. This is the PLAN's architecture: PostgreSQL
serves only the top 50 per job, and B5 measures serving latency. If the
swap's `INSERT … SELECT` becomes the bottleneck at 100x, that is a serving
capacity question (Supabase or local PostgreSQL), not a Spark one.

## 6. How we prove it

The argument above is a complexity argument. The report needs evidence
alongside it:

1. **Correctness on any partitioning.** Tests compute the digest of the same
   rows with 1, 4 and many partitions and in shuffled order, and require the
   same result. A pure-Python version of the same steps must agree with the
   Spark version.
2. **Bounded driver load.** A test inspects what is collected and fails if
   the digest returns more than one row to the driver.
3. **Scaling measurements.** Time the audit and digest steps separately, as
   well as the whole stage, at 1x, 10x and 100x (B2) and with 2, 4 and 8
   executors (B3). Record run IDs and counts in `lake.run_manifest`. The
   expectation to confirm: time roughly linear in N, roughly inversely
   proportional to executors, and constant driver memory. Member 1 owns the
   B2/B3 harness; publish supplies the timings.
4. **Honest reporting.** Report measured numbers as measured, estimates as
   estimates, and synthetic 10x/100x data as synthetic (root AGENTS.md).

### 6.1 Laptop measurements (2026-12-05)

#### Prototype, four columns

Before implementation, a throwaway prototype of the sum-based digest ran in
the local Spark container (Spark 3.5.5, `local[2]`, so 2 cores). It hashed
synthetic rows of four columns (`id`, `job_id`, `score`, `rank`) as compact
JSON with SHA-256 in `mapInPandas`, and summed eight 32-bit words as
`DECIMAL(38,0)`. These rows are smaller than the twelve contract columns, so
real rows will cost more per row.

| Rows | Partitions | Seconds | Rows returned to the driver |
| --- | --- | --- | --- |
| 1M | 4 | 4.8 | 1 |
| 2M | 8 | 11.4 | 1 |
| 4M | 16 | 21.1 | 1 |
| 8M | 32 | 39.2 | 1 |

What the prototype showed:

- **Time grows linearly with rows:** about 5 seconds per million rows on
  2 cores.
- **The result does not depend on partitioning:** 200,000 rows in 1, 5 and
  37 partitions, and in shuffled order, gave the same nine numbers.
- **A duplicated row changes the result,** so a duplicate is detected.
- **The driver received one row** in every run, whatever the size.
- **Python encoding stays.** A version with Spark's built-in
  `sha2(to_json(...))` and `conv` was slower (10.4 s at 1M, 64.9 s at 8M
  rows). Keeping the Python encoder also keeps the pure-Python version and the
  Spark version identical by construction.

#### Implementation, twelve contract columns

After implementation, a throwaway script timed `compute_run_digest` from
`common/digest.py` on synthetic `lake.matches` rows with all twelve contract
columns, built with `spark.range`. Every seventh row has a null
`semantic_score`. The session came from `conf/local.yaml`: the same
container, Spark 3.5.5, `local[2]` and 1 GB of driver memory. A 10,000-row
warm-up ran first and is not reported. Each size ran once. These are laptop
measurements, not Dataproc measurements.

| Rows | Partitions | Seconds | Rows returned to the driver |
| --- | --- | --- | --- |
| 1M | 4 | 12.2 | 1 |
| 2M | 8 | 24.5 | 1 |
| 4M | 16 | 53.6 | 1 |
| 8M | 32 | 106.6 | 1 |

What the implementation showed:

- **Time grows linearly with rows:** about 12 to 13 seconds per million rows
  on 2 cores, about two and a half times the prototype. Each row now has
  twelve columns to encode instead of four. This run did not profile where
  the extra time goes.
- **Arrow batches help a little.** An earlier version of the implementation
  read the batches through pandas (`mapInPandas`) and took 14.9, 28.5, 57.3
  and 111.1 seconds for the same sizes. Reading them as Arrow record batches
  (`mapInArrow`) saves 4 to 18 percent, so the pandas conversion was not the
  main cost. Both versions gave the same digest at every size.
- **The driver received one row** in every run.
- **The plan matches section 4.4:** `explain()` printed one
  `Exchange SinglePartition` between the partial and the final aggregate,
  over `PythonMapInArrow _hash_batches`.

Limits of this evidence: in `local` mode the executors and the driver share
one JVM, so it cannot show driver memory separately. Each size ran once, so
the timings carry no spread. The plan shape is the same on Dataproc, but the
1x, 10x and 100x numbers still need B2 and B3 runs on the cluster.

## 7. Limits

- **Accidental change, not attack.** An unkeyed additive hash reliably detects
  accidental differences: a changed value, a missing row, an extra or
  duplicated row. Someone deliberately crafting rows could, in principle,
  find different content with the same sums. Clarke et al. prove resistance
  to that only with a secret key. Publish uses the digest to tell a retry
  from changed content inside a trusted pipeline, so this is acceptable.
  If resistance to deliberate collisions were ever required, Facebook's
  LtHash ([Lewi et al. 2019](https://eprint.iacr.org/2019/227);
  [engineering post](https://engineering.fb.com/2019/03/01/security/homomorphic-hashing/))
  keeps the same add-the-parts design and is collision-resistant without a
  key, with at least 200 bits of security. Its state is 1,024 numbers of
  16 bits (2 KB) instead of nine, still fixed whatever the data size, so the
  scaling argument is unchanged. We record it as a possible
  upgrade and do not build it.
- **Deletions after publication** stay visible until the next published run
  ([#31](https://github.com/swati68/PrismaLake/issues/31)).
- **Fixture ledger.** The committed fixture ledger uses the old fixture-script
  digest until [#32](https://github.com/swati68/PrismaLake/issues/32) is done.

## References

- [ADR 1: Publication](decisions/0001-publication.md);
  [run lifecycle](run-lifecycle.md) §6–§7;
  [stages/publish/README.md](../stages/publish/README.md)
- data-diff (Datafold): segment checksums as the sum of per-row MD5-derived
  integers.
  [Technical explanation](https://data-diff.readthedocs.io/en/latest/technical-explanation.html);
  [Datafold slides](https://speakerdeck.com/mark3t1ng/datafold-bde)
- Apache Spark: an order-independent checksum built from the XOR and SUM of
  per-row checksums.
  [Review discussion](https://www.mail-archive.com/reviews@spark.apache.org/msg1573586.html)
- D. Clarke, S. Devadas, M. van Dijk, B. Gassend, G. E. Suh, *Incremental
  Multiset Hash Functions and Their Application to Memory Integrity
  Checking*, 2003.
  [MIT DSpace](https://dspace.mit.edu/handle/1721.1/149987)
- Google Data Validation Tool: aggregate table hash with `bit_xor` of row
  hashes.
  [google-pso-data-validator 1.2.0](https://pypi.org/project/google-pso-data-validator/1.2.0)
- Snowflake: `HASH_AGG`, an order-independent aggregate hash of a table.
  [Documentation](https://docs.snowflake.com/en/sql-reference/functions/hash_agg)
- Trino: `checksum()`, an order-insensitive checksum aggregate.
  [Aggregate functions](https://trino.io/docs/current/functions/aggregate.html)
- J. Lin, *Monoidify! Monoids as a Design Principle for Efficient MapReduce
  Algorithms*, 2013. [arXiv:1304.7544](https://arxiv.org/abs/1304.7544)
- Apache Spark: the last merge of `treeAggregate` moved from the driver to an
  executor.
  [SPARK-36419](https://issues.apache.org/jira/browse/SPARK-36419);
  [Cloudera: when to add a shuffle](https://docs.cloudera.com/cdp-private-cloud-base/7.1.8/tuning-spark/topics/spark-admin-when-to-add-a-shuffle-transformation.html)
- Spark scheduler throughput: A. Gittens et al., *Matrix Factorization at
  Scale*, 2016. [arXiv:1607.01335](https://arxiv.org/pdf/1607.01335);
  [AWS Glue: parallelize tasks](https://docs.aws.amazon.com/prescriptive-guidance/latest/tuning-aws-glue-for-apache-spark/parallelize-tasks.html)
- K. Lewi, W. Kim, I. Maykov, S. Weis, *Securing Update Propagation with
  Homomorphic Hashing*, 2019 (LtHash).
  [IACR ePrint 2019/227](https://eprint.iacr.org/2019/227)
