# Contract decisions and ownership status

The approved [PLAN](../docs/PLAN.pages), especially Sections 5 and 7, governs
required fields and ownership. The [proposal](../docs/Project%20Proposal.docx)
defines objectives. Swati Singh is Member 1. Neither this document nor an
implemented schema, helper, fixture or passing test substitutes for an affected
teammate's agreement on an unspecified shared interface.

The foundation provides a usable development baseline. Member 1's finalized
defaults are distinguished below from shared interfaces and member-owned choices.

## Contract freeze

The table contracts are **frozen as of 2026-11-24**, when the Member 3
integration branch (matcher-aware manifest, `(run_id, matcher)` partitioning of
`lake.matches`, publication decisions) merged to `main`. Frozen means the
machine-readable schemas in `contracts/schemas/` and the SQL generated from them:
tables, fields, types, nullability, keys, partitions and write modes. From now on
a change needs agreement from every affected owner and lands with its generated
SQL, fixtures, tests and consumers in one change, as the PLAN requires.

The freeze does not settle owner-reserved algorithms (extraction, scoring,
uncertainty, publication internals) or behavior rules that the foundation audit
lists as under review, such as ranking ties; see
[the critical issues report](../docs/audits/2026-11-24-critical-issues.md).
Those are decided by their owners and only become a contract change if they
alter a schema.

## Decision authority

| Category | Status and approval responsibility |
| --- | --- |
| Explicit PLAN requirements | Required now; owner discretion does not remove required fields, stages or behavior |
| Member 1 implementation defaults | Finalized below for source/raw/state handling and the current local foundation; no Member 2/3 implementation sign-off needed |
| Shared interfaces not specified by the PLAN | Current development defaults; everyone whose producer, consumer or tests are affected must agree before freeze |
| Member 2 implementation choices | Reserved to Member 2; any choice already illustrated or enforced by shared artifacts remains provisional where unspecified by the PLAN |
| Member 3 implementation choices | Reserved to Member 3; the publication ledger design is decided below, other serving and analysis choices remain open where unspecified by the PLAN |
| Dataproc-dependent choices | Unverified remotely; Member 1 coordinates platform verification, Member 2 verifies feature/model execution, and Member 3 verifies serving/analysis dependencies |

Ownership does not permit unilateral breaking changes to a frozen interface.
After freeze, retain the PLAN's affected-owner agreement rule and update schemas,
generated SQL, fixtures, tests and consumers together. Before freeze, Member 1 can
finalize owned source/raw/state defaults without waiting for approval of another
member's internal algorithms; downstream owners must confirm their consumption
of the exposed interface, not reapprove Member 1's implementation method.

## Requirements already fixed by the PLAN

- Preserve the PostgreSQL → Iceberg → Spark → PostgreSQL architecture and
  independent, safely rerunnable stages keyed by `run_id`. Modules exchange
  tables, not implementation imports. Airflow invokes stage entry points only.
- Section 5 defines the source, raw lake, ingestion-state, feature, match,
  run-manifest and serving fields. Feature identifiers are named `id`. Scores
  use 0–1 and timestamps use UTC. Raw tables retain source fields, add
  `ingested_at`/`run_id`, and partition by category. Deleted records never match.
- Feature embeddings are normalized and 384-dimensional. The PLAN specifies
  initial `all-MiniLM-L6-v2`, distributed `mapInPandas`, and one model load per
  executor. These requirements do not finalize extraction or matcher parameters.
- Matching has LSH, keyword and exact matchers behind one interface, top 50
  per job, configured score weights, and documented uncertainty ranges.
- Serving retains every match column, publishes LSH only, has the
  `(job_id, run_id, rank)` index and the required latest-successful-run view.
  Member 3 uses staging followed by a final swap in one transaction.
- Every stage appends timing and row counts to `lake.run_manifest`. CI validates
  contracts and the full fixture pipeline as real stages become available.

The approved ownership and Nov 17–30, 2026 schedule remain unchanged.

## Finalized Member 1 defaults

These are the adopted defaults for Member 1's current foundation and future
owned ingestion implementation. Finalized design does not mean an ingestion job
has been implemented: `common/watermarks.py` only validates replay windows.

### Source schemas and raw Iceberg tables

| Concern | Finalized Member 1 default |
| --- | --- |
| Source identifiers | Nonempty TEXT `candidate_id` / `job_id`, with PostgreSQL primary keys |
| Text and categories | TEXT in PostgreSQL, STRING in Spark; preserve raw source text |
| Experience | Nullable finite, nonnegative DOUBLE PRECISION / DOUBLE |
| Candidate nullability | `title`, `skills_text`, `experience_years`, `category`, `english_level` nullable; `resume_text` required but may be empty |
| Job nullability | `required_skills_text`, `experience_required`, `category` nullable; `title` required/nonempty and `description` required but may be empty |
| English level | Keep a nullable `english_level` column when unavailable, rather than varying schemas by environment |
| Source change metadata | Required UTC `updated_at` and nonnull BOOLEAN `is_deleted`; explicitly assign timestamps on every insert/update/soft deletion |
| Raw lake fields | Preserve source types/nullability, add nonnull UTC `ingested_at` and nonempty STRING `run_id` |
| Raw lake identity and layout | Current state keyed logically by source ID; category-only partitions, Iceberg format v2, history retained in snapshots |
| Ingestion state | Exactly `table_name` (nonempty STRING logical source name) and `watermark` (nonnull UTC TIMESTAMP); one logical row per source table |

All source JSON fields are present, with explicit nulls where permitted. Required
source timestamps have no implicit DDL default. They are simulated ingestion
metadata, not Djinni's original modification times. Source and raw nullability
choices are finalized by Member 1; downstream missing-feature handling remains
Member 2's decision. Notify consumers of this source contract before freeze.

PostgreSQL physically enforces its declared keys and checks. Iceberg declares
types/nullability but does not enforce logical primary keys or cross-table
references; Member 1 must enforce raw/state uniqueness in the eventual job.

### Watermarks, ingestion state and retries

- Serialize ingestion per source table; concurrent independent watermark writers
  are unsupported. Capture one source-database upper bound at attempt start,
  using a **60-second safety lag**, and keep that bound fixed for the attempt.
- Read the inclusive interval `[watermark - lookback, upper_bound]` using a
  **300-second lookback**. With no state row, perform an initial read covering
  all source rows through the upper bound. Replay equal-timestamp boundaries;
  strict `updated_at > watermark` alone is not the adopted read contract.
- Merge by source ID, retaining soft-deleted rows. Do not overwrite newer
  source timestamps with older replayed rows. Conflicting payloads for one ID
  at an equal timestamp must fail, not be resolved arbitrarily.
- Commit the raw Iceberg table first, then advance that source's watermark.
  These are separate table commits. Failure between them requires replay through
  the same idempotent ID merge. Never advance after a failed merge or regress
  the watermark. Another source table's successful commit is not rolled back
  by a failure in its peer table; each state row records its own progress.
- Ingestion retries reuse the logical `run_id` with a distinct attempt start.
  The eventual ingestion job must prevent duplicate current-state rows. Shared
  conventions for completed downstream run identity are reviewed separately below.

The lag/lookback values and single-writer method are **Member 1 defaults finalized
now**, not items waiting for Members 2 or 3 to choose. They remain configuration
parameters. A future adjustment belongs to Member 1 unless it changes a shared
contract or a frozen interface.

**Capture limitation:** timestamp-based ingestion requires disciplined source
updates and bounded transaction/late-commit delay. It cannot detect arbitrarily
backdated changes, hard deletes or arbitrarily late commits. Member 1 must verify
those source assumptions and arrange reconciliation/full rescans before claiming
complete change capture. Finalizing defaults does not prove the bound holds in
an uninspected source, implement CDC or claim unconditional lossless ingestion.

### Local configuration and shared infrastructure implementation

Member 1 finalizes the current local baseline: PostgreSQL 16 + pgvector;
Spark `local[2]`; Iceberg HadoopCatalog at `file:///warehouse/local/source`; persistent
PostgreSQL/warehouse/Airflow-log volumes; Airflow LocalExecutor with a separate
metadata database; an isolated Spark/test Python environment; generated private
credentials and a read-only source role plus scoped serving writer. Loopback
ports default to 55432 (PostgreSQL) and 8080 (Airflow) and remain configurable.

[README](../README.md) records the local version pins; image digests, jar
checksums and `requirements.lock` define that baseline. The Spark, Scala, Python,
Java major and JDBC pins follow the manually verified Dataproc runtime. Fresh
local builds and remote execution each require verification.

YAML inheritance, environment substitution, explicit 10x/100x overlays, table
mapping, Spark/JDBC I/O helpers, UTC handling, credential redaction, local fixture
loading, and read-only preflight tooling are Member 1 implementation choices.
The scale generator writes directly to isolated lake destinations.
Owning `common/` does not give
Member 1 sole authority over downstream semantic policies encoded in a validator.

## Shared interface decisions requiring agreement

The following are implemented development defaults, **not finalized by Member 1**.
They remain in current artifacts so each member can develop against one usable
baseline. Affected owners must confirm or propose coordinated changes before
freeze. Preserve the baseline until a coordinated change is agreed.

| Current interface default | Agreement required |
| --- | --- |
| Feature key `(run_id, id)`; `id` references the corresponding raw source ID | Members 1 and 2; Member 3 where analysis consumes the convention |
| Match key `(run_id, job_id, candidate_id, matcher)` and unique `(run_id, job_id, matcher, rank)` | Members 2 and 3; Member 1 updates shared schema/test tooling |
| `lake.matches` partitioned by `(run_id, matcher)`, one slice per matcher task | Decided by Member 3 as foundation work; Member 2 owns the write method within it |
| Top-50 interpreted per matcher; contiguous 1-based ranks; descending score, candidate-ID tie break, no padding | Member 2 proposes ranking behavior; Member 3 confirms consumer interpretation |
| Feature/score nullability, empty skills, unit-vector tolerance of 1e-6, and score ranges containing final score | Member 2, with Member 3 for publishing/analysis consumers |
| Table-based access to raw experience/deletion metadata for matching | Members 1 and 2, plus Member 3 for publication freshness |
| Full table-to-snapshot mapping in saved `inputs.snapshots` run configuration | All affected stage owners |
| One primary driving snapshot in manifest `input_snapshot_id` | All stage owners; current proposal: candidates for features, candidate_features for match, matches for publish, null for PostgreSQL ingestion |
| Immutable completed run outputs; safe retries under the same logical run ID | All stage owners; individual stage algorithms remain with their owners |
| Terminal manifest status/attempt and executor-count conventions | All owners, including benchmark consumers |
| Publication support ledger and run-success visibility across PostgreSQL/Iceberg | Member 3 leads; ledger design now decided by Member 3 (see [run lifecycle](../docs/run-lifecycle.md)); Member 2 still confirms match/run interface, Member 1 shared logging/config support |

Current JSON schemas describe fields, types, nullability, logical keys,
partitioning and write modes. Generated SQL mirrors those choices. Types use
STRING/TEXT, DOUBLE, BIGINT counts/snapshot IDs, INT ranks/executor counts,
BOOLEAN and UTC TIMESTAMP/TIMESTAMPTZ; skills and embeddings use Spark arrays.
For downstream tables, the choices beyond explicit PLAN requirements remain
provisional even though validators and tests currently enforce them, except
the publication ledger decided by Member 3 (see the Member 3 section below).

## Member 2 decisions to confirm or implement

Member 2 owns `stages/features/`, `stages/match/` and B4. The PLAN fixes the initial
embedding model, dimensions, distributed execution and matcher families, but not:

- Text preprocessing, skill extraction/NLP tooling, deduplication details,
  confidence and `unmapped_text_ratio` definitions, `text_length` measurement,
  empty-text behavior, or calibration/interpretation of extraction uncertainty.
- Model revision/dependencies and executor loading/cache details within the
  PLAN's once-per-executor `mapInPandas` requirement.
- Matcher API details and parameters, LSH candidate-generation settings,
  keyword/exact baseline implementation, or B4 recall/runtime methodology details.
- Scoring formula and weights (`matching.weights` is currently null), missing
  component treatment, tie handling, or how score ranges are constructed.

The current shared schema makes feature fields nonnull, permits empty skills and
nullable component scores, and requires final score/score range/rank/time. `id` keys,
per-matcher rank rules and numerical tolerance need the shared review above.
They do not choose a scoring algorithm. No probabilistic meaning or calibration
of `score_low`/`score_high` is established by checking their ordering.

The current metadata proposal joins feature `id` to raw `candidate_id`/`job_id`
through named tables at recorded snapshots, supplying experience and deletion
metadata without adding fields to Section 5 or importing ingestion code. Member 2
must confirm the consumption/snapshot strategy with Member 1. Deleted entities
must remain excluded regardless of which compliant table-based access method
is agreed.

## Member 3 decisions to confirm or implement

Member 3 owns `stages/publish/`, `analysis/`, report figures/structure and B5 with
Member 1. The PLAN requires staging, one-transaction final swap, LSH-only serving,
the specified columns/index, and `latest_matches`. The
[run lifecycle](../docs/run-lifecycle.md) gives the full Write–Audit–Publish
sequence and the status of each step.

### Decided by Member 3

- **Published** means made visible to the application through `latest_matches`
  by Write–Audit–Publish; it is distinct from a stage having succeeded. Pipeline
  success lives in `lake.run_manifest`, publication in `prismalake.published_runs`.
  The PLAN's "latest successful run" is read as the latest published run.
- `prismalake.published_runs` is the publication ledger and keeps exactly its five
  current fields: `run_id`, UTC `published_at`, nullable `input_snapshot_id`,
  `row_count` and `content_sha256`. It has no `status` column: every row is a
  publication, failures belong to the manifest, and the ledger stays append-only.
- Published runs are immutable and retained; a recomputation uses a new `run_id`.
- A same-digest retry is a no-op; different content under an already published
  `run_id` is rejected.
- The latest run is the highest `(published_at, run_id)`.

### Open or provisional Member 3 items

- Decided in [ADR 1](../docs/decisions/0001-publication.md): the staging table
  `prismalake.matches_staging`, the publisher lock on `prismalake.matches`, the
  scalable digest in `common/digest.py`, failing the audit on an empty run, and
  auditing deletions against the current raw tables without filtering rows.
- Still open: refresh interval and post-publication deletion visibility (with
  Member 1, [#31](https://github.com/swati68/PrismaLake/issues/31)). The PLAN's
  deleted-record exclusion cannot be weakened.
- Whether a recomputation under a new `run_id` reruns every stage or reuses
  upstream outputs (with Members 1 and 2).

The support table and view are implemented shared serving DDL whose ledger
design Member 3 has decided; the publisher (`stages/publish/`) implements it and
is tested on fixtures, not yet on a real run. Do not remove
the required latest view, matcher or uncertainty fields. Do not claim
exactly-once execution or a distributed PostgreSQL/Iceberg transaction; repair
after a PostgreSQL commit but failed manifest append is a rerun that takes the
same-digest no-op path.

Member 3 also chooses analysis implementation, notebooks, charts, anonymization
and report presentation within the PLAN's humanist requirements. Proxy groups
and their edges are decided by Member 3 in
[ADR 4](../docs/decisions/0004-proxy-groups.md); the edges are checked
against the loaded data (ADR 4 D4).
Uncertainty interpretation and analysis metric semantics still need agreement
with Members 1 and 2; Member 3 proposes them
([ADR 2](../docs/decisions/0002-analysis-scope.md)). The analyze stage and its
report figures are implemented and tested on fixtures
([ADR 5](../docs/decisions/0005-analysis-outputs.md)); no findings or portraits
exist yet, because no real run has been analyzed.

## Manifest convention awaiting shared confirmation

The current `common.run_logging.log_run` implementation appends one observed
terminal event, `SUCCEEDED` or `FAILED`, per attempt. `(run_id, stage, started_at)`
is the proposed attempt identity.

`lake.run_manifest` has a nullable `matcher` column (`lsh`, `keyword` or
`exact`), required for `stage = 'match'` and null for every other stage. It is
an additive extension of the PLAN Section 5 `run_manifest` field list. The
schema rejects any other combination, and `log_run` rejects an invalid
stage/matcher combination before the attempt starts, so no `FAILED` manifest
event is written for it. `lake.matches` is partitioned by `(run_id, matcher)`,
so each matcher task's slice is its own partition. Member 3 decided both as
foundation work so B4 can attribute runtime per matcher. Iceberg scopes MERGE
and overwrite conflict validation by the write's conflict-detection filter, not
the partition spec, so validation is scoped to one slice only when the write
filters the target by literal `run_id` and `matcher` predicates (in the MERGE
condition, or a partition-scoped overwrite). Member 2 still owns the write
method (`x-write-mode` and keys are unchanged) and must pass `matcher=` to
`log_run` for every match event. The attempt identity stays
`(run_id, stage, started_at)`; whether to include `matcher` in it is an open
shared convention for all owners. `common.tables.initialize_lake` validates
existing layouts before creating any missing tables. A pre-freeze warehouse may
have unpartitioned `lake.matches` and a manifest without `matcher`. Use an
isolated fresh warehouse, or review the
[data-preserving migration](../docs/team-handoff.md#check-an-existing-iceberg-warehouse).
Counts are nonnegative and finish cannot
precede start. The measurement convention implemented by the logger is the
observed peak number of simultaneously registered non-driver Spark workers
during the attempt. It uses retained registration and removal timestamps in
Spark's status store and excludes the manifest write. Local `num_executors=1`
represents the local execution process. A registered worker may have run no
tasks, and Spark's retention window can omit removed workers under high churn.
The logger warns on a configured/observed mismatch. B3 uses fixed allocation
and excludes cases with mismatched peaks or unverified measurement provenance.
Existing manifests do not carry a measurement version. Confirm this definition
and Dataproc behavior with benchmark consumers before publication.

Zero workers and unavailable telemetry cannot produce a valid frozen manifest
row. The driver writes a structured terminal diagnostic with the real zero or
null measurement, work status, counters and `manifest_write_confirmed=false`
when an Iceberg append cannot be confirmed. The confirmation flag is diagnostic
metadata and does not appear in Iceberg. A stage error remains the primary
exception. For inspection and recovery, see the [ingestion runbook](../stages/ingest/README.md#recover-an-unconfirmed-manifest-write).

Append-only manifest behavior is required by the PLAN. Exact status vocabulary,
attempt identity, primary-input meaning and benchmark counting rules are shared
conventions, not a unilateral Member 1 freeze. The helper never overwrites old
rows; the example manifest file is validated but not seeded. A hard process death
may prevent a terminal append, so absence does not mean success. Recovery across
systems belongs to the relevant stage owner and shared integration agreement.

## Dataproc-dependent decisions requiring verification

Manual Dataproc checks confirmed Spark 3.5.3, Scala 2.12.18, Python 3.11.14,
Java 11, Iceberg 1.8.1 read/write on HDFS and JDBC 42.7.8 connectivity to the
Supabase session pooler. [The deployment runbook](../docs/dataproc.md) lists
the outstanding PostgreSQL-on-Dataproc network, role, disk and HDFS checks
for the actual source and serving profiles.

Member 2 must verify compatible model/package versions, distribution and loading
on every executor, offline model access if needed, and actual distributed runtime.
Member 3 must verify serving transactions/permissions and JupyterHub/analysis
requirements. Supabase capacity and the need for a demo subset also remain
unverified. Use the approved PLAN's conditional fallbacks only when evidence
requires them; no university infrastructure is changed by this foundation.

The [local handoff](../docs/team-handoff.md#canonical-local-djinni-run) records
the independent real-data ingest and scale workflow. Full standalone YARN
execution and PLAN benchmark measurements remain pending.

Technical references: [Iceberg catalogs](https://iceberg.apache.org/docs/1.8.1/spark-configuration/),
[Iceberg DDL](https://iceberg.apache.org/docs/1.8.1/spark-ddl/),
[Spark 3.5.3 runtime requirements](https://spark.apache.org/docs/3.5.3/),
[Airflow LocalExecutor](https://airflow.apache.org/docs/apache-airflow/2.10.5/core-concepts/executor/local.html).

## Scope and handoff status

The shared validators, SQL and fixture examples support independent stage
development. Fixture embeddings and scores are mocked. Member 1 implemented
the ingestion CLI, real-data preparation and loading, scale generation, shared
runner, Airflow DAG and benchmark harnesses. The full-pipeline verifier requires
all real stage entry points. The serving ledger/view and associated tests are
shared contracts. The publisher implements staging, locking and empty-run policy per
[ADR 1](../docs/decisions/0001-publication.md). Analysis writes protected
aggregates under `prismalake`.

Member 3 declared the contract freeze above as project architect. Raise an
objection on the matching audit issue and resolve it with every affected owner.
Member 1 defaults need no additional approval of another member's internal
implementation. Commit and push only as authorized by the current task.

## Member 2 decisions (features and matching)

Implemented with fixture tests; details in `stages/features/README.md` and
`stages/match/README.md`.

- **Features:** skill dictionary extraction (lighter replacement for Spark NLP),
  word-based `unmapped_text_ratio`, heuristic `extraction_confidence` (a score,
  not a probability), empty text = `[]`/0/0.0/0.0, MiniLM via its ONNX export,
  model pinned to commit `fa97f6e7cb1a59073dff9e6b13e2715cf7475ac9`. Deleted
  entities receive no features; each run recomputes all live entities.
- **Ranking and ties (Issue #8):** proposed by Member 2, `final_score`
  descending then `candidate_id` ascending, per `(run_id, job_id, matcher)`,
  contiguous from 1, top 50, no padding; `final_score` rounded to 6 decimals.
  Awaiting Member 3 confirmation for publish/analysis.
- **Matcher selection (Issue #6):** optional `--matcher` flag. The stage CLI
  runs all three without a selector. The serving runner passes `lsh` explicitly.
- **Scoring:** weights semantic 0.5, skill 0.3, experience 0.2 in config;
  missing components renormalized; `[score_low, score_high]` is a plausible
  range, not a calibrated interval.
- **Metadata access:** match joins feature `id` to raw tables for experience
  and deletion at the raw snapshots pinned by features. The two successful
  feature outputs are pinned separately. Matching shares these four inputs
  across invocations. Retain the pins and completed match snapshots for the
  agreed retry and analysis window.
