# Proposal: a dbt layer on top of the publication

Status: accepted, 2026-12-19. Also the end-to-end acceptance run of
dataprof master as the 0.16 release candidate.

## Goal

An accepted publication hands over to a dbt project that builds marts from
it. The marts get the same promise the published layer has: a failed or
suspicious build never replaces what consumers of the marts read, and every
mart names the publication it was built from.

```
... -> accepted: published.* views move, publication event recorded
    -> dbt build into marts_<run> (reads published.* only)
    -> dataprof checks on each mart, baseline = last accepted marts
    -> accepted: marts.* views move, transformation event recorded
    -> otherwise: evidence kept, marts.* unchanged, status shows the lag
```

## The handover contract

1. **dbt reads `published.*` and nothing else.** Declared as dbt sources.
   Candidate schemas and `control.*` are not sources. dbt never sees an
   unaccepted batch.
2. **One publication per build.** The runner passes
   `--vars '{publication_id: ..., run_id: ...}'`. An `on-run-start` hook
   fails the build if `control.active_publication` does not match, and every
   mart carries `publication_id` as a column. A mart row therefore always
   names its batch.
3. **The runner owns the sequence, dbt owns the SQL.** The runner holds the
   workspace lock across publish, dbt and the mart swap, so nothing can
   publish between two model builds. DuckDB allows one writing process: the
   runner commits the publication, closes its connection, calls dbt in
   process through `dbtRunner`, then reopens to gate and swap.
4. **Marts are swapped, not built in place.** dbt builds into a run-scoped
   schema (`marts_<run>`, through the target schema). After the gates the
   runner replaces the `marts.*` views in one transaction, the same pattern
   `publish.replace_views` uses. A half-finished `dbt build` is never
   visible.
5. **No network.** `send_anonymous_usage_stats: false`, `--no-version-check`,
   no `dbt deps` (no packages). This keeps the repo rule "no network after
   `uv sync`".

## Who checks what

| Edge | Tool | Checks |
| --- | --- | --- |
| candidate -> published | dataprof + SQL (as today) | volume, nulls, keys, types, bounds, freshness, drift vs last accepted batch; currency set and orders->customers reference in SQL (G6, G11) |
| published -> marts | dbt tests | row rules on models: `unique`, `not_null`, `relationships`, `accepted_values` on derived columns |
| published -> marts | dataprof | profile-level gates on each mart against the last accepted marts: row count drop, null rate increase on joined attributes, value bounds on aggregates, quality score drop |

dataprof runs in the runner, on the mart as a DuckDB relation, with one
policy file per mart read by `check(policy=...)` (new in 0.16, #1623). No
dbt package, macro or adapter for dataprof: that keeps dataprof free of dbt
code.

## Ledger

One new append-only table, `control.transformations`: transformation id,
run id, publication id, dbt invocation id, digests of `manifest.json` and
`run_results.json`, dataprof verdict and report per mart, outcome, and the
marts schema that went live. A pointer table `control.active_marts`
(dataset group, transformation id, publication event id) is replaced in the
swap transaction, as `control.active_publication` is. `status` shows the
active marts and whether they lag the active publication. `rollback` does not
rebuild marts by itself: `status` shows the lag and `transform` rebuilds.

## Failure semantics

- dbt fails or a dbt test fails: outcome `rejected`, marts unchanged, the
  published layer keeps the new batch (it was accepted on its own terms).
- A dataprof mart gate fails: the same.
- Inconclusive (dataprof cannot decide, for example a mart without a
  baseline whose policy does not allow that): exit 2, marts unchanged.
- Crash between dbt and the swap: `transform` again builds a fresh schema;
  the leftover one stays as evidence and is never read.
- Options: `--profile-max-rows` caps mart profiling (inconclusive, no swap);
  `--rebaseline --reason` gates without the active marts as baseline, for a
  deliberate model change.
- Export: each attempt writes its summary, decision and mart reports beside
  dbt's artifacts; `export` takes a transformation ID to rewrite them.
- Retention: after each attempt that built a schema, the runner keeps the
  live schema and the two newest other attempt schemas and drops the rest. The fault points go
  in `faults.py` like the existing ones.

## Demo scenario (one the ingestion gates cannot catch)

`unmapped_country`: customers start arriving with a valid country code that
the `country_regions` seed does not map. Ingestion passes: the code is
non-null text and the customer keys hold. `orders_enriched` left joins the
seed, so those orders get a NULL region (guest orders get `'guest'`, so a
NULL region means only "unmapped"). dbt's `accepted_values` ignores NULLs, so
the dbt tests pass; the dataprof mart gate (`max_null_count` on `region`)
rejects it, and the marts stay on the previous build. The repair is a code
change, as it would be in real life: the operator adds the seed row and runs
`transform`. The demo does this on a copy of the dbt project in the
workspace.

The fan-out case is a test, not a demo step: a duplicated seed row doubles
orders in `orders_enriched`, and dbt's `unique` test on `order_id` rejects
the build.

## Layout and pins

- `src/pipeline_reference/transform/` holds the dbt project: `dbt_project.yml`, `profiles.yml`
  (the DuckDB path comes from an env var the runner sets), `models/`,
  `seeds/`.
- New command `transform` (builds the active publication; takes
  `--project-dir` to use another copy of the dbt project), and
  `run --transform` to chain it after an accepted publish. `demo` runs the
  scenario above.
- Pins: `dbt-core==1.12.8`, `dbt-duckdb==1.12.0` (latest on PyPI
  2026-12-19). Check that dbt-duckdb accepts `duckdb==1.5.6` before
  pinning.
- dataprof: the master build for this branch (RC run). Move the pin to
  `0.16.0` after the release. Findings go to `docs/findings.md` as today.

## Release-candidate value

This exercises, on master: Arrow-stream profiling of DuckDB relations,
`check(policy=...)` with the strict loader (closes G5), baselines across two
layers, and `compare()` between accepted marts. Each gap found is recorded
as a finding and, if a release blocker, fixed in dataprof before 0.16.

## Decisions (2026-12-19)

Marts swap through run-scoped schemas; dbt chains from `run --transform` and
also runs alone as `transform`; the demo uses `unmapped_country`, and the
fan-out join is a test.
