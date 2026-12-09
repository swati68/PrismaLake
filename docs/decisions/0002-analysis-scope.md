# 2. Analysis: entry point and order of work

- **Status:** Accepted
- **Date:** 2026-12-05
- **Decided by:** Member 3 (Ashley Goluoglu), owner of `analysis/`
- **Feature:** analysis (`analysis/`)

## Context

The analyze stage must read the lake tables and `lake.run_manifest` and produce
charts and aggregate exports. These cover information loss, score-range
overlap, top-50 share versus pool share for each proxy group, semantic versus
keyword visibility, and one anonymized portrait per key finding. The PLAN does
not fix the entry-point filename, the chart library or the proxy groups.
Proxy groups need agreement with Members 1 and 2. No chart library is in
`requirements.lock`, and adding a dependency needs Ashley's approval.

## Decisions

### D1. Publish first, analysis next

The first set of work (2026-12-05) builds the publication digest and the
publish stage. Analysis code starts after that.

**Why:** publish completes the PostgreSQL → Iceberg → Spark → PostgreSQL loop
that the PLAN centers on, and its decisions are all within Member 3's
authority. Analysis still depends on proxy groups other members must agree
to, and on a chart library not yet chosen.

### D2. Entry point `analysis/run.py`, with the stage CLI

Analysis is run as
`spark-submit analysis/run.py --config conf/<env>.yaml --run-id <id>`,
the same command-line interface as every stage. Its pure logic lives in
`analysis/core.py`.

**Why:**
- Airflow and the plain Dataproc run script can call every stage the same way.
- The manifest event (`stage = 'analyze'`) is keyed by the same `run_id`.

### D3. Proxy groups proposed to Members 1 and 2 before any code uses them

The proposed proxy groups follow the PLAN:

- experience band;
- category;
- profile length;
- English level, if the data has it.

They are proxies, never demographic labels. Their definitions are in
[ADR 4: Proxy groups](0004-proxy-groups.md).

### D4. Chart library chosen in the analysis batch

Settled by [ADR 5](0005-analysis-outputs.md) D3: matplotlib.

The chart library is chosen when the analysis work starts, and added only
with Ashley's approval, following the dependency rules in AGENTS.md.

## Consequences

- `analysis/` stays empty during the first set of work.
- The analyze row of the run-lifecycle failure table stays open until the
  analysis batch.

## References

- [PLAN](../PLAN.txt), Data Humanism analysis;
  [analysis instructions](../../analysis/README.md);
  [run lifecycle](../run-lifecycle.md) §5.5
- [ADR 1: Publication](0001-publication.md)
- Michael Nygard,
  [Documenting architecture decisions](https://cognitect.com/blog/2011/11/15/documenting-architecture-decisions)
