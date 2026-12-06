# Glossary

One word per concept. Code, SQL, tests, docs and the report use the **Word**
column. The **Not** column lists synonyms that must not be used. Field and table
names come from `contracts/schemas/*.schema.json`; this glossary explains them
and does not change them. Where a definition belongs to another member or is
still open, the row says so; the glossary fixes the word, not the decision.

The PLAN predates this glossary and uses some words listed under **Not**. Read
the PLAN's "strategies" as matchers, "lossiness" as information loss, "experience band" as the
experience proxy, and one band as one proxy group.

## Source data and ingestion

| Word | Meaning | Not |
| ---- | ------- | --- |
| candidate | A person's profile: `app.candidates`, raw `lake.candidates`, keyed by `candidate_id`. | talent, resume (the text is `resume_text`), profile |
| job | An open position: `app.jobs`, raw `lake.jobs`, keyed by `job_id`. Its text is `description` and `required_skills_text`. | posting, vacancy, job description |
| source table | An operational PostgreSQL table in the `app` schema that ingestion reads. | origin table |
| raw table | `lake.candidates` or `lake.jobs`: source rows merged by ID with their source text and soft deletions kept, plus `ingested_at` and `run_id`. | bronze table, staging (staging means publication staging) |
| soft deletion | Marking a source row deleted by setting `is_deleted = true` and bumping `updated_at`, instead of removing it. A row with `is_deleted = true` is **soft-deleted**. Incremental ingestion can only see deletions made this way. Soft-deleted entities never appear in matches. | tombstone, hard delete (unsupported), removed |
| watermark | The highest `updated_at` ingestion has committed for one source table, stored per source in `lake.ingestion_state`. Each ingest replays from the watermark minus the 300-second lookback up to a bound 60 seconds behind the source clock. | cursor, checkpoint, high-water mark |
| ingest | The stage that reads source tables over Spark JDBC and `MERGE`s changes into raw tables. | load, import, sync |

## Lake and runs

| Word | Meaning | Not |
| ---- | ------- | --- |
| lake | The Iceberg namespace `lake` (in catalog `prismalake`) and its tables. The project as a whole is a lakehouse; in code and docs the tables live in "the lake". | lakehouse (for the tables), data lake |
| warehouse | The Iceberg warehouse location from config: `file:///warehouse` locally, HDFS on Dataproc. Never the PostgreSQL database. | lake (for the location) |
| run | One logical pass of the pipeline, identified by `run_id`. Every stage of a run writes under the same `run_id`. Published runs are immutable and recomputing one uses a new `run_id`; immutability of other completed runs is under shared review. | job (a job is a posting), batch, execution |
| stage | One step of a run: `ingest`, `features`, `match`, `publish` or `analyze`. Each has its own entry point and communicates only through agreed tables. | step, phase, task (a task is an Airflow task) |
| attempt | One execution of a stage for a run. Retries reuse the `run_id` with a new `started_at`; the proposed attempt identity is `(run_id, stage, started_at)`. | try, retry (for the execution itself) |
| manifest | `lake.run_manifest`, the append-only record of stage attempts. | run log, audit log |
| manifest event | One row in the manifest: the terminal `SUCCEEDED` or `FAILED` status of one attempt, with timing, counts and executors. Written by `common` `log_run`. | log entry, run record |
| input snapshot | The one primary Iceberg snapshot a stage read, recorded as `input_snapshot_id`. | source version |
| slice | The rows of `lake.matches` for one `(run_id, matcher)`. Proposed (Member 3, to confirm with Members 1 and 2): each matcher task writes only its own slice. | partition (the Iceberg partition is the storage of a slice) |
| overlay | A config file layered on an environment config with `load_config(..., overlays=[...])`, such as `conf/scale_10x.yaml`. | profile, override file |
| fixture | A small committed synthetic dataset (`fixture-v1`) for developing and testing stages without upstream output. | sample, mock data |

## Features

| Word | Meaning | Not |
| ---- | ------- | --- |
| features | The stage, and its outputs `lake.candidate_features` and `lake.job_features`: extracted skills, embedding and quality measures per entity per run. | NLP output, enrichment |
| `id` (in feature tables) | The feature tables' key. It holds the `candidate_id` or `job_id` of the entity; alias it on joins (`id AS candidate_id`). Kept as `id` because the contract is frozen. | — |
| skills | The extracted skill array of a candidate or job. | tags, keywords (keyword is a matcher) |
| extraction confidence | `extraction_confidence`: how sure skill extraction is, 0–1. | certainty, quality score |
| embedding | A normalized 384-dimensional `all-MiniLM-L6-v2` vector of an entity's text. | vector (alone), encoding |
| information loss | Source text that extraction could not map to features. Measured by `unmapped_text_ratio`, which Member 2 defines. | lossiness, data loss |

## Matching and scoring

| Word | Meaning | Not |
| ---- | ------- | --- |
| match | One scored `(job_id, candidate_id)` row in `lake.matches` for a run and matcher. | pair (a pair is unscored), recommendation, result |
| candidate pair | A `(candidate, job)` combination considered for scoring. LSH reduces the number of candidate pairs. | match (before scoring) |
| matcher | One way of producing matches, the `matcher` column: `lsh`, `keyword` or `exact`. All share one interface. | strategy, method, algorithm |
| LSH | The `lsh` matcher: MLlib locality-sensitive hashing over embeddings. The only matcher that is published and served. | ANN, approximate matcher |
| keyword matcher | The `keyword` matcher: the text-matching baseline. Its method is Member 2's choice. | text matcher |
| exact matcher | The `exact` matcher: the evaluation baseline that LSH recall@50 is measured against in B4. Never a production all-pairs join; its sample is Member 2's choice. | brute force, ground truth |
| component score | One of `semantic_score`, `skill_score`, `experience_score`, each 0–1 and nullable. | sub-score, feature score |
| final score | `final_score`: the combined 0–1 score that ranks matches. | total score, overall score |
| score range | The fields `score_low` and `score_high`, the uncertainty around `final_score`. Their construction and meaning are Member 2's to define. | uncertainty bounds, score bounds, confidence interval |
| rank | 1–50 position of a match among a job's top 50 for one run and matcher. | position, order |
| top 50 | The 50 highest-ranked candidates per job per run and matcher. | top-k, shortlist |

## Publication and serving

| Word | Meaning | Not |
| ---- | ------- | --- |
| publication | Copying a run's LSH matches from the lake into PostgreSQL by Write–Audit–Publish: audit the lake rows, write to staging, then swap to final in one transaction. The verb is **publish**. | export, sync, load |
| staging | The staging table (by default `prismalake.matches_staging`: the configured serving table name plus `_staging`): the PostgreSQL rows of a run written after the audit and before the swap; invisible to the application. | temp table, scratch |
| published run | A run whose matches are visible to the application through `latest_matches`. Distinct from a run whose stages succeeded in the manifest. | live run, active run |
| ledger | `prismalake.published_runs`: one row per published run with its five fields. | registry, publication log |
| digest | `content_sha256`: a SHA-256 over a run's published rows, computed by `common/digest.py` from the count and sums of row-hash words on executors ([ADR 1](decisions/0001-publication.md) D6). Same-digest retry is a no-op; a different digest for a published `run_id` is rejected. | checksum, fingerprint |
| serving table | `prismalake.matches`, the PostgreSQL table the application reads. | output table, results table |
| latest matches | The `prismalake.latest_matches` view: matches of the published run with the highest `(published_at, run_id)`. | current matches, live view |

## Analysis and benchmarks

| Word | Meaning | Not |
| ---- | ------- | --- |
| proxy | An attribute used to group candidates for visibility analysis, such as experience, category or profile length. Not a demographic. | band, demographic, segment |
| proxy group | One value or bucket of a proxy, such as one experience range or the category "QA". Defined in [ADR 4](decisions/0004-proxy-groups.md). | proxy band, cohort, segment |
| suppressed group | A proxy group with fewer than `min_group_size` candidates, which no chart or export shows under its own label: it is **merged into `other`**, or **left out** with its whole proxy when that proxy cannot reach the minimum. `prismalake.analysis_suppressed_groups` lists suppressed groups without counts. Defined in [ADR 4](decisions/0004-proxy-groups.md) D2.5. | hidden group, small group |
| pool share | A proxy group's share of all candidates. Compared with its share of top-50 slots. | population share, base rate |
| visibility | How often a proxy group appears in top-50 slots relative to its pool share. | exposure, fairness (not measured) |
| matcher shift | Per proxy group, how many candidates reach some top 50 with `lsh` only, `keyword` only, both or neither. | visibility gain, matcher swap |
| score-range overlap | Per matcher and rank, how many jobs have that rank's score range overlapping the next rank's and rank 1's. Defined in [ADR 5](decisions/0005-analysis-outputs.md) D4. | tie rate, rank uncertainty |
| analysis table | One of the `prismalake.analysis_*` tables holding a run's analysis measures. Defined in [ADR 5](decisions/0005-analysis-outputs.md) D1. | export, report table |
| portrait | One anonymized candidate or job that illustrates a key finding. | persona, case study, example user |
| benchmark | One of B1–B5 as defined in AGENTS.md: B1 pgvector exact, B2 data scaling, B3 executor scaling, B4 LSH recall@50, B5 serving latency. | experiment, test (tests are pytest) |
