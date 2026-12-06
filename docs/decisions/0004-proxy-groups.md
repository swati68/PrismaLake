# 4. Proxy groups for the Data Humanism analysis

- **Status:** Accepted
- **Date:** 2026-12-05
- **Decided by:** Member 3 (Ashley Goluoglu), owner of `analysis/`
- **Feature:** analysis (`analysis/`)

## Context

The PLAN's Data Humanism analysis asks what the pipeline loses and whom the
ranking hides. It compares groups of candidates. Djinni has no demographic
data, so PLAN §10 names four proxies: experience, job category, profile
length, and English level if the data has it.
[ADR 2](0002-analysis-scope.md) D3 kept these four and left their
definitions open. This ADR fixes the definitions, the rules shared by every
proxy, and the alternatives we rejected.
[How analysis works](../how-analysis-works.md) explains the reasoning at
length.

## Decisions

### D1. Four proxies, each testing one way the pipeline could hide a candidate

| Proxy | Source field (owner) | Proxy groups | Way of hiding it tests |
| --- | --- | --- | --- |
| Experience | `lake.candidates.experience_years` (Member 1) | under 1 year; 1 to under 3; 3 to under 5; 5 to under 10; 10 or more; not stated | If `experience_score` rewards years of experience (its formula is Member 2's open decision), juniors and career changers may be pushed out of top-50 lists. |
| Category | `lake.candidates.category` (Member 1) | each category with at least 1% of the pool; other categories; not stated | Skill extraction may work better where skill words are standard ("Java", "React") than in roles such as marketing or project management, so whole categories could rank lower. |
| Profile length | `lake.candidate_features.text_length` (Member 2) | quartiles of the 1x pool: shortest 25%, second 25%, third 25%, longest 25% | A short text gives the embedding and the skill extractor less to work with. This proxy links information loss to visibility. |
| English level | `lake.candidates.english_level` (Member 1) | each level the data uses, in its order, not merged; not stated | The data is Djinni's English split. Candidates with less English may write shorter texts with fewer keywords, so the semantic and keyword matchers may treat them differently. |

Each experience group includes its lower edge, so every value falls in
exactly one group. Spark's `approxQuantile` computes the profile length edges
on the executors, with relative error 0.001, over the same non-deleted pool
as D2 rule 2.

**Why these four:** PLAN §10 prescribes them. Each one uses only input fields
that the frozen contracts already hold, and each tests a different way the
ranking could hide a candidate.

### D2. Rules shared by every proxy

1. **Proxies describe candidate data, not people.** The report calls them
   proxy groups and never presents them as demographic labels.
2. **The pool is the run's candidates.** The pool is every candidate in the
   run's input snapshot of `lake.candidates` with `is_deleted = false`. A
   top-50 slot is a row in `lake.matches`. Every row there has rank 1 to 50,
   and each matcher has its own slots.

   *Amended 2026-12-06: which snapshot.* The run's input snapshot is the
   `input_snapshot_id` of the run's latest succeeded `features` event in
   `lake.run_manifest` (on a tie in `finished_at`, the larger snapshot ID).
   Without such an event the analysis reads the current snapshot and
   records `candidates_snapshot_source = 'current'`. This relies on the
   features event's `input_snapshot_id` being the raw `lake.candidates`
   snapshot, which [run lifecycle](../run-lifecycle.md) still marks
   Proposed. Pending Member 2's confirmation.
3. **A missing value is its own proxy group, "not stated".** No candidate is
   dropped, because a missing field is itself information loss.
4. **Edges are fixed once.** They come from the 1x run and are stored in
   config, so reruns and the 10x and 100x runs stay comparable.
5. **Small proxy groups are suppressed.** No chart or export shows a
   proxy group with fewer than 20 candidates. Such a suppressed group is
   merged into "other" or left out, and the report says which.

   *Amended 2026-12-06: the merge is complementary.* Every group below 20
   joins "other". If "other" then holds some candidates but still fewer
   than 20, the smallest shown group joins it too, repeated until "other"
   reaches 20. A proxy that cannot reach 20 that way is left out entirely.
   **Why:** leaving out one suppressed group is not enough. A proxy's shown groups
   would sum to less than the pool, and the pool size and each matcher's
   slot total are published, so subtraction would give the suppressed group's
   size and slots. With the complementary merge, every shown group has at
   least 20 candidates and a proxy's shown groups sum to the pool, so no
   difference of published counts isolates a suppressed group. The list of
   suppressed groups names them and says whether each was merged or left out,
   without their sizes.
6. **Each proxy is analyzed on its own.** The one cross is experience by
   English level, shown only where every cell meets rule 5.
7. **The analysis assigns proxy groups itself.** It reads `lake.candidates`,
   `lake.candidate_features` and `lake.matches`. No other stage's table or
   contract changes.

### D3. Category is compared with both pools

Jobs mostly match candidates in their own category, so a category's share of
top-50 slots depends on how many jobs that category has. The analysis compares
each category's top-50 share with its pool share and with its share of the
non-deleted jobs.

### D4. Values to check when the Djinni data is loaded

These edges are Member 3's judgment, not yet checked against the data. When
Member 1 loads the 1x data, Member 3 checks the following and amends this ADR
if needed:

- the values `english_level` takes, and how many candidates have none;
- the order of the English levels. Until the loaded values are known,
  charts plot them in alphabetical order; set their order then;
- the range of `experience_years`, whether it holds whole numbers, and how
  "10 or more" is stored;
- the number of distinct `category` values, and how many hold at least 1% of
  the pool;
- whether `english_level` and `experience_years` are ever missing in the
  data, since the contracts allow nulls but a "not stated" proxy group may
  turn out empty;
- that the candidate texts are in English, as the PLAN's English split
  implies.

Member 2's open definitions of `text_length` and `unmapped_text_ratio`
(ASSUMPTIONS.md) should cover the same text, so that profile length and
information loss describe the same thing.

### D5. Profile-length edges: computed at 1x, then fixed

The profile-length edges are three `text_length` values, the 25th, 50th and
75th percentiles of the 1x pool. They split candidates into the four
profile-length groups.

- If `analysis.profile_length_edges` in config is empty, the run computes
  the edges with `approxQuantile`, uses them, and records them in
  `prismalake.analysis_runs` with `edges_source = 'computed'`. Member 3 then
  copies the 1x values into `conf/base.yaml`.
- The run refuses to compute edges from fewer than `min_group_size`
  text lengths: each edge is one candidate's length, so a smaller pool would
  publish single candidates' values (D2.5).
- Once set in config, every run uses them (`edges_source = 'config'`).
- A 10x or 100x run (`scale.factor > 1`) without edges in config fails
  before reading data.

**Why:** a group must mean the same texts in every run. If each run
computed its own quartiles, every run's "shortest 25%" would hold 25% of its
pool by construction, and the length behind that label would move with the
data. Synthetic 10x and 100x data need not have the 1x length distribution,
so a comparison across scales would compare different texts under one name.
With fixed edges, a profile-length group is a fixed length range, and a
change in its pool share is itself a finding. Fixed edges also make group
assignment a comparison per row, with no percentile job at scale.
[How analysis works](../how-analysis-works.md) §3.3 explains
`approxQuantile`.

## Rejected

- **Fields the contracts do not keep.** The contracts keep only title, resume
  text, skills text, years of experience, category and English level. If the
  Djinni source has more, such as location or salary expectation, using it
  needs a contract change, and after the freeze that needs everyone's
  agreement.
- **Proxies built from the pipeline's own output**, such as the number of
  extracted skills or `extraction_confidence`. They come from Member 2's
  extraction. Grouping by them would explain the pipeline's losses with the
  pipeline's own output. They are measured per proxy group as outcomes
  instead. Profile length is different: `text_length` measures the input
  text, not what the model produced.
- **Inferred demographics**, such as gender guessed from names or nationality
  guessed from writing style. Djinni has no demographic data, and the PLAN
  names no inferred proxy. We reject inference because such guesses are
  often wrong, and they would attach a label to real people.
- **Profile completeness**, the number of optional fields a candidate left
  empty (title, skills text, years of experience, category, English level).
  It uses only input fields and fits the information loss question, but it
  overlaps with profile length. Revisit it if the 1x data shows the two
  differ.

## Consequences

- The analysis code can be written against these definitions; the edges live
  in config.
- ADR 2 D3 is settled by this ADR.
- The glossary's "proxy group" row points here.

## References

- [PLAN](../PLAN.txt) §10, Data Humanism analysis;
  [analysis instructions](../../analysis/AGENTS.md)
- [ADR 2: Analysis entry point and order of work](0002-analysis-scope.md)
- [How analysis works](../how-analysis-works.md)
- [Contract assumptions](../../contracts/ASSUMPTIONS.md), Member 2's open
  feature definitions
