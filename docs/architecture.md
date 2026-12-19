# Architecture

## Ownership

| Part | Owns |
| --- | --- |
| dlt | extraction, normalization, loading, the frozen schema contract |
| dbt | SQL marts (`orders_enriched`, `revenue_by_region`), seeds, row tests |
| dataprof | profiles, gate checks and their verdicts (candidate and mart layers) |
| DuckDB | storage, SQL assertions, transactions |
| this repo | runs, readiness, outcome, publication, transformation swap, recovery, evidence |

## Run lifecycle

```
created -> loading -> ready -> evaluated (accepted | rejected | inconclusive | operational_error)
                  \-> blocked (contract or readiness)
                  \-> load_failed | input_error
```

- Each attempt gets a run ID, a candidate schema `cand_<run_id>` and its own
  dlt pipeline. A retry never reuses a candidate.
- The run records the active publication when it is created (its base), its
  contract version, and digests of that version's `columns.json` and stored
  dlt schema. Later commands load the recorded version and refuse it if those
  files changed.
- Ready means: dlt reported no failed jobs, every load ID is complete in
  `_dlt_loads`, both tables exist, columns and types match `columns.json`,
  retained inputs still match the manifest.

## Gates

- dataprof: row floor (`min_rows`), no nulls in required columns (exact
  `max_null_count`), a null-rate limit on `orders.customer_id`, unique business
  keys (`unique_columns`), a freshness ceiling on `orders.ordered_at`
  (`max_date_age`, 2 days), amount bounds (`min_value`, `max_value`), a
  declared type per column (`column_types`), and a required completeness
  assessment, `scope="full_source"`, on the explicit business projection
  (`contracts/v1/policy.json`). Each batch is profiled at its manifest's
  `as_of` day, so the evidence does not depend on when it was evaluated, and
  each report records the batch's input digest as its `source_version`.
- Change from the baseline, decided by dataprof: row count drop, the rise of
  the `orders.customer_id` null rate, and the overall score drop. The
  baseline is the evaluation that published the run's base publication: the
  last accepted batch when the run started. A batch that does not pass leaves
  it where it was; every evaluation of a run uses the same one. The first
  batch has none, and dataprof records that. A baseline from another contract
  version leaves the score rule undecided, so the run is inconclusive;
  `promote --rebaseline` accepts such a run without a baseline, on purpose.
  Each evaluation stores dataprof's `compare()` of the baseline and the run.
- SQL: currency set, orders to customers reference.
- Outcome: any failed check rejects; otherwise any inconclusive check makes
  it inconclusive; otherwise accepted. An unknown verdict is an error.
- Not gated: overall and dimension scores. They are kept in the stored
  reports.

## Publication

One transaction on the runner's connection:

1. profile and assert
2. decide publication and insert the evaluation with both its outcome and
   that decision
3. if publishing: replace both views, insert the event, move the pointer
4. commit

Who may publish: `run` and `resume` publish an accepted run only while its
base is still active (otherwise `stale_conflict`); `reevaluate` never
publishes; `promote` publishes an accepted run deliberately, with a reason.

An exception rolls back and is then recorded as an `operational_error`
evaluation in a new transaction. Exports are written after commit and can be
regenerated with `export`.

## Transformations (dbt marts)

`transform` (and `run --transform` after an accepted publication) builds marts
from the active publication while holding the workspace lock:

1. Close the runner's DuckDB connection (keeping `.lock`) and invoke `dbt build`
   in process via `dbtRunner` into a fresh schema `marts_<transformation_id>`,
   writing dbt artifacts under `exports/transformations/<id>/`.
2. An `on-run-start` macro fails the build if `control.active_publication` for
   `shop` does not match the `publication_id` var.
3. Read the outcome from `run_results.json`: dbt test failures reject the
   attempt; dbt errors record `operational_error`.
4. Reopen the connection and in one transaction profile each mart directly from
   DuckDB (`source_version` = publication event ID), check it against
   `policies/<mart>.json` with the active marts' reports as baseline, and if
   accepted replace `marts.orders_enriched` and `marts.revenue_by_region`,
   append the `control.transformations` row, and move `control.active_marts`.
5. After commit, write one report per mart, `decision.json` and `summary.txt`
   beside dbt's artifacts in `exports/transformations/<id>/` (regenerated with
   `export <transformation_id>`), then prune old attempt schemas.

`rollback` moves `published.*` only; `status` reports that `marts.*` lags the
active publication until `transform` rebuilds it.

## Evidence

| Table | Holds |
| --- | --- |
| `control.runs` | batch ID and digest, manifest, candidate, base publication, contract version and digests, versions |
| `control.run_stages` | stage history per run |
| `control.evaluations` | policy and contract digests, projections, Arrow schemas, reports, gate results, SQL results, outcome, publication decision; the baseline used and the comparison with it in `detail` |
| `control.publications` | publish, promote and rollback events with previous target and reason |
| `control.active_publication` | current target per dataset group |
| `control.transformations` | transformation ID, publication and run IDs, `marts_schema`, dbt invocation ID, digests of `manifest.json` and `run_results.json`, policy digests, dataprof reports and gates, outcome, live schema, comparison against baseline |
| `control.active_marts` | current transformation and publication event per dataset group |

Rows are appended, never updated. Source digests cover retained input bytes only.
Nothing here attests against changes made to the database outside the runner.

## Limits

- One runner per workspace (OS lock); readers open the database after it exits.
- Full snapshots only; no incremental loads.
- One dataset contract, customers and orders, versioned. Not a general schema
  framework.
