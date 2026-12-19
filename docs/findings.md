# Findings

Glue this reference writes because a library lacks something. Each entry names
the evidence and the smallest upstream change, and the issue once filed.

## dataprof

| ID | Gap | Evidence | Possible change |
| --- | --- | --- | --- |
| G1 | Timeliness compares dates with the current clock; the reference date is internal. Gates on the overall score or timeliness drift as the calendar moves. | `TimelinessCalculator::new` uses `Utc::now()`; `with_reference_date` is crate-private (0.12.0) | Shipped in 0.14.0 as `reference_date` (AndreaBozzo/dataprof#903); policy v4 profiles each batch at its manifest's `as_of` and gates freshness with `max_date_age` |
| G2 | No per-column uniqueness check. `max_duplicate_rows` counts entire rows, so a reused business key in otherwise distinct rows passes. | `tests/test_scenarios.py::test_duplicate_ids_are_distinct_rows_to_dlt` | Shipped in 0.14.0 as `check(unique_columns=...)` (AndreaBozzo/dataprof#904); policy v4 uses it and the SQL `unique.*` assertions are gone |
| G3 | No row-count check. An empty table fails only through `require_metrics`; a truncated batch passes. | `truncated_snapshot` scenario | Shipped in 0.13.0 as `check(min_rows=...)` (AndreaBozzo/dataprof#905); policy v2 uses it and the SQL `volume.*` assertions are gone |
| G4 | The report drops the source type: Arrow `decimal128(12,2)` is reported as `Float`, `timestamp[us, tz=UTC]` as `Date`. | `arrow_schemas` stored beside each report in `control.evaluations` | Shipped in 0.14.0 as `native_type` (AndreaBozzo/dataprof#906); `arrow_schemas` is still stored beside each report. A declared type per column is `check(column_types=...)` in 0.15 (AndreaBozzo/dataprof#1025); policy v5 uses it, `numeric_country_codes` scenario |
| G5 | A policy is keyword arguments; the reference serializes and digests it itself. | `Contract.policy_digest` | Strict JSON policy loader shipped in 0.16.0 RC as `check(policy=path)` (AndreaBozzo/dataprof#1623); mart gates in `src/pipeline_reference/transform/policies/<mart>.json` use it directly, with profiling hints beside the policy (`policies/hints.json`) |
| G6 | Value-domain rules (`amount >= 0`, currency set) are SQL. | `range.*`, `domain.*` assertions | Bounds shipped in 0.15 as `check(min_value=..., max_value=...)` (AndreaBozzo/dataprof#908); policy v5 uses them and the SQL `range.*` assertion is gone. Sets stay SQL until exact value counts exist (AndreaBozzo/dataprof#1067, 0.16.0), see below |
| G9 | A report profiled from an Arrow stream has no source identity of its own: no content digest or modification time, which 0.15 records for local files and HTTP reads (AndreaBozzo/dataprof#866). | `source_identity` is `None` without `source_version=` | By design: the caller names the data. Policy v5 passes the batch's input digest as `source_version`; `tests/test_acceptance.py::test_each_verdict_names_the_data_it_describes` |
| G10 | `python -m dataprof.check`, and so the GitHub Action, took no reference date and no semantic hints. Through the Action a freshness rule read the clock, and key columns could not be declared identifiers, so `column_types` could not require `identifier`. | `.github/workflows/acceptance.yml` passes each batch's `as_of` as `reference-date` and the contract's hints; `ci/action-orders.policy.json` adds `max_date_age` and the `identifier` key types | Shipped in 0.15.0 as `--reference-date` and the hint flags (AndreaBozzo/dataprof#1467, flags only, no policy keys); the Action passes them from v2.1.0 (AndreaBozzo/dataprof-action#4) |
| G11 | A reference between tables (every `orders.customer_id` exists in `customers`) needs two sources; a profile covers one. | `reference.orders.customer_id` SQL assertion | A key set saved with one report and read by the other's check, the containment side of AndreaBozzo/dataprof#1417 |
| G7 | A development build reports the last release's version, so evidence from it cannot be told apart from the release's. | `versions` in `control.evaluations`; `tests/test_compat.py` | Shipped in 0.13.0: `generator` in every report and `capabilities().commit` (AndreaBozzo/dataprof#907); runs record it as `versions.dataprof_build` |
| G8 | Since 0.13.0 an absolute rule decides on the two-decimal value a check shows (AndreaBozzo/dataprof#1090). A 0% null limit passes a null rate below 0.005%, so the 0% limits on keys are exact only up to 20,000 rows. | `tests/test_scenarios.py::test_one_null_key_past_20000_rows_is_rejected` | Shipped in 0.13.1 as `check(max_null_count=...)` (AndreaBozzo/dataprof#1119); policy v3 uses it for every 0% limit |

### G6: bounds yes, sets no

- Bounds fit a profile-level check: a full scan reports exact `min` and `max`
  (`amount min=-1.0` on a planted negative), and a partial scan can still
  witness a violation. whylogs gates the same way (`greater_than_number`,
  `is_in_range` on a profile).
- Sets do not: the report holds no values, and a profile-derived set check is
  unsound at high cardinality. whylogs 1.6.4
  `frequent_strings_in_reference_set` passed with one invalid value among
  5,000 distinct valid ones; it caught the same value among 3. The sound
  tools test every row: dbt `accepted_values`, Soda `valid values`, Deequ
  `isContainedIn`.
- dataprof's own line (AndreaBozzo/dataprof#841): threshold policies over
  profile metrics, not arbitrary expectations.

## dlt

| ID | Gap | Evidence | Possible change |
| --- | --- | --- | --- |
| D1 | `schema_contract="freeze"` on a new dataset rejects tables the pipeline schema already knows; a stored schema must be imported per run. | `spikes/02_dlt_contracts.py` | By design: a new dataset resets the pipeline schema; the documented route is `import_schema_path` (dlt-hub/dlt#4539) |
| D2 | `pipeline.run()` changes `search_path` on a connection the caller passed in. `main` still resolves, so the risk is a same-named table being shadowed. | `spikes/01_route_and_transactions.py` | Not filed; low impact |
| D3 | A dataset named like the DuckDB catalog (the database file stem) fails with an ambiguous reference. dlt logs a warning first; the error then suggests a concurrent-pipeline retry. | bootstrap in `ingest.py` | Known: dlt-hub/dlt#176 and the warning |
| D4 | Without a contract, an uncoercible value loads as NULL plus a `__v_text` variant column. Documented behavior; listed because it hides type errors from a downstream null check. | `spikes/02_dlt_contracts.py` | None; the reference freezes the schema |

## DuckDB

None. Transactional view replacement and crash recovery behaved as needed
(`tests/test_publication.py`, `tests/test_recovery.py`).
