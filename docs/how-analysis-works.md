# How analysis works

This document explains what the Data Humanism analysis asks, why it compares
candidates by proxy groups, and why we chose these proxies and rejected
others. It is written for the team and for the report. The binding rules are
in [ADR 4: Proxy groups](decisions/0004-proxy-groups.md) and
[ADR 2: Analysis scope](decisions/0002-analysis-scope.md).

> **Status, 2026-12-06.** The proxy groups are defined and the analyze stage
> and its charts are implemented, tested on fixtures only
> ([ADR 5](decisions/0005-analysis-outputs.md)). No findings exist yet. The
> edges in section 3 are not yet checked against the loaded Djinni data
> (ADR 4 D4).

## 1. The question

The PLAN asks two questions about the pipeline:

- What does it lose? Text the skill extractor cannot map is information loss,
  measured per candidate as `unmapped_text_ratio`.
- Whom does the ranking hide? Each job shows its top 50 candidates. A
  candidate outside every top 50 is invisible to the employers using the app.

The analysis answers both for groups of candidates, not only on average. An
average can look fine while one group loses most of its text or almost never
reaches a top 50.

## 2. Why proxies

Djinni records no gender, age, nationality or other demographic data. We do
not infer any (section 5). Instead we group candidates by attributes the data
does hold. These attributes are proxies: they describe a candidate's data, not
who the candidate is. The report always calls them proxy groups.

A good proxy meets three tests:

1. It comes from an input field the frozen contracts already hold, so no
   other stage changes.
2. It is not the pipeline's own output, so it can explain the pipeline's
   behavior without circular reasoning.
3. It points to a specific way the pipeline could hide a candidate, so a gap
   between proxy groups has an explanation we can check.

## 3. The four proxies and what each tests

PLAN §10 names the four proxies. Each tests a different way the pipeline could
hide a candidate.

### 3.1 Experience

Source: `lake.candidates.experience_years`. Proxy groups: under 1 year, 1 to
under 3, 3 to under 5, 5 to under 10, 10 or more, and not stated.

The matcher computes an `experience_score`. Its formula is Member 2's open
decision. If it rewards years of experience, a candidate with few years may
score low on every job, even with the right skills. The experience proxy
shows whether juniors and career changers are pushed out of top-50 lists.
The edges are Member 3's judgment until the 1x data is checked (ADR 4 D4).

### 3.2 Category

Source: `lake.candidates.category`. Proxy groups: each category with at least
1% of the pool, other categories, and not stated.

Skill extraction depends on recognizing skill words. In software roles these
words are standard, such as "Java" or "React". In roles such as marketing or
project management they vary more. If extraction misses more skills in some
categories, those candidates get lower skill scores and fewer top-50 slots.
Below 1% of the pool, a category's top-50 share is too noisy to read, so
small categories are combined.

Jobs mostly match candidates in their own category. A category with few jobs
gets few top-50 slots even if its candidates are matched fairly. The analysis
therefore compares each category's top-50 share with its share of candidates
and with its share of jobs.

### 3.3 Profile length

Source: `lake.candidate_features.text_length`. Proxy groups: the four
quartiles of the 1x pool, from the shortest 25% to the longest 25%.

A short text gives the embedding model and the skill extractor less to work
with. This proxy links the two PLAN questions: do candidates who write little
lose more of their text, and are they also hidden more often? Quartiles give
four proxy groups of equal size, so their shares compare fairly.
`text_length` measures the input text, not a model result, so it passes test
2 in section 2.

**What the edges are.** The edges are three lengths: the 25th, 50th and 75th
percentiles of `text_length` in the 1x pool. A candidate whose length is below
the first edge is in the shortest 25%, and so on.

**Why 1x fixes them for every run.** The edges turn "short profile" into a
fixed length range. If the 10x or 100x run computed its own quartiles, its
shortest 25% would always hold a quarter of its pool, whatever its texts
look like, and the length behind the label would move with the data. The
synthetic scale data need not have the 1x length distribution, so the same
label would name different texts, and visibility across scales would not
compare. With the 1x edges stored in config, every run uses the same ranges.
If a scale run has more short texts, that shows up as a larger pool share for
the shortest group, which is information rather than noise. ADR 4 D5 holds
the rule: before the 1x edges are stored, a run computes and records its own;
a scale run without stored edges fails.

**What `approxQuantile` does.** An exact percentile needs every value in
sorted order, which means a global sort of the whole pool across the cluster.
Spark's `DataFrame.approxQuantile` avoids that. Each executor builds a small
summary of its partition's values, a variant of the Greenwald–Khanna quantile
summary, and Spark merges the summaries. The summary size depends on the
allowed error, not on the number of rows, so executor memory and the data
sent to the driver stay small at any scale. With relative error 0.001, the
returned edge's rank is within 0.1% of the pool size of the true percentile's
rank: for about 230,000 candidates, within about 230 places. Only the three
edge values reach the driver.

References: Apache Spark,
[`DataFrame.approxQuantile`](https://spark.apache.org/docs/3.5.5/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.approxQuantile.html);
M. Greenwald and S. Khanna, "Space-efficient online computation of quantile
summaries", SIGMOD 2001.

### 3.4 English level

Source: `lake.candidates.english_level`. Proxy groups: each level the data
uses, in its order, and not stated.

The data is Djinni's English split. ADR 4 D4 lists a check of this for when
the data is loaded. Candidates with less English may write
shorter texts with fewer standard keywords. The keyword matcher may then miss
them, while the semantic matcher may still find them, or the reverse. This
proxy shows which matcher serves these candidates better. The levels are
already ordered and few, so they are not merged.

## 4. How proxy groups are used

ADR 4 D2 lists the rules. In short:

- The pool is every non-deleted candidate in the run's input snapshot.
- A missing value is its own proxy group, "not stated". No candidate is
  dropped, because a missing field is itself information loss.
- Edges are fixed once from the 1x run, so the 10x and 100x runs compare.
- No chart shows a proxy group with fewer than 20 candidates.

For each proxy group the analysis computes:

| Measure | Meaning |
| --- | --- |
| Information loss | The distribution of `unmapped_text_ratio`. |
| Visibility | The proxy group's share of top-50 slots divided by its pool share, per matcher. A value of 1 means it appears as often as its size predicts. |
| Semantic versus keyword | The share of its candidates who reach some top 50 with `lsh` but not with `keyword`, and the reverse. |
| Score-range overlap | Per matcher and rank, not per proxy group: how often a rank's score range overlaps the next rank's and rank 1's, so a rank gap may not be a real difference ([ADR 5](decisions/0005-analysis-outputs.md) D4). |

Each key finding gets one anonymized portrait: one traced candidate described
with proxy groups and a paraphrase, never an ID or quoted text.

## 5. What we left out, and why

### 5.1 Fields the contracts do not keep

The contracts keep only title, resume text, skills text, years of experience,
category and English level. If the Djinni source has more, such as location
or salary expectation, using it needs a contract change. The contracts are
past freeze, so that needs everyone's agreement, and none of these fields
answers a PLAN question better than the four proxies.

### 5.2 Proxies built from the pipeline's own output

The number of extracted skills and `extraction_confidence` are easy to
compute. But they come from Member 2's extraction. Grouping candidates by them
would explain the pipeline's losses with the pipeline's own output, which is
circular. The analysis measures them per proxy group as outcomes instead.

### 5.3 Inferred demographics

Djinni has no demographic data, and the PLAN names no inferred proxy. We
chose not to guess gender from names or nationality from writing style. Such
guesses are often wrong, and they would attach a label to real people who
never gave it.

### 5.4 Profile completeness

Profile completeness counts how many optional fields a candidate left empty:
title, skills text, years of experience, category and English level. It uses
only input fields and fits the information loss question. It overlaps with
profile length, since candidates who skip fields often write little. We add
it only if the 1x data shows the two proxies differ.

## 6. Limits

- The data comes from one country's job site and covers IT roles only. The
  findings describe this pipeline on this data, not hiring in general.
- A proxy is not a cause. A gap between proxy groups shows where to look, and
  each portrait checks one case by hand.
- The edges are judgment until the 1x data is checked (ADR 4 D4).
