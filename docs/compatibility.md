# Compatibility

## Supported set

Locked in `uv.lock`. Verified on Windows 11 with:

| Package | Version |
| --- | --- |
| Python | 3.12.13 |
| dataprof | 0.16.0 |
| dbt-core | 1.12.8 |
| dbt-duckdb | 1.12.0 |
| dlt | 1.31.0 |
| duckdb | 1.5.6 |
| pyarrow | 26.0.0 |
| portalocker | 4.4.0 |
| sqlglot | 30.21.0 (constrained, see below) |

## Known issues

| Library | Affected | Effect here | Handling | Tracking |
| --- | --- | --- | --- | --- |
| sqlglot | 30.22.0 with dlt 1.31.0; fixed in dlt 1.32.0 | `pipeline.dataset()[...].arrow()` raises `TypeError` in lineage | `sqlglot<30.22` constraint while dlt stays at 1.31.0; drop it when dlt is bumped to 1.32.0 or later. Only the route parity test uses this API | dlt-hub/dlt#4537, fixed by dlt-hub/dlt#4538 |
| dataprof | 0.12.0, fixed in 0.13.0 | `N/A`, `None`, `\N` are values, not nulls | Fixture IDs never use them; `tests/test_compat.py` | AndreaBozzo/dataprof#813 |
| dataprof | 0.12.0, fixed in 0.13.0 | Zero-padded codes are typed integer | Fixture IDs carry a letter prefix; `tests/test_compat.py` | AndreaBozzo/dataprof#814 |
| dataprof | 0.12.0 to 0.13.1, fixed in 0.14.0 | Timeliness reads the clock | Policy v4 profiles at the manifest's `as_of` | [findings](findings.md) G1 |
| dataprof | 0.13.0 to 0.15.0 | A 0% null limit decides on the two-decimal value, so a null rate below 0.005% passes | From 0.13.1, policy v3 decides the 0% limits with `max_null_count` | [findings](findings.md) G8 |

## Development builds

| dataprof build | Result |
| --- | --- |
| master `e8635ff7` (2026-12-19), reports `0.15.1` | 0.16 RC: all 88 existing tests pass unchanged; dbt mart gates (`check(policy=...)`, Arrow-stream profiling of DuckDB relations including `DECIMAL(38,2)`, baselines and `compare()`) pass in `tests/test_transform.py` and `demo` |
| 0.16.0 release (2026-12-20) | The RC wheel pin is replaced by `dataprof==0.16.0` from PyPI: all 105 tests pass, including the dbt mart gates in `tests/test_transform.py`, and `demo` observes every expected outcome |
| master `b0710865` (2026-12-02), reports `0.14.1` | Acceptance scenario steps 1 to 7 pass (`tests/test_acceptance.py`, policy v5); on the 0.15.0 release they pass too, and step 8 (`acceptance.yml` through Action v2.1.0) passed in run 47651066873 |
| master `fbaf78d` (2026-10-10), reports `0.12.0` | Both `tests/test_compat.py` fixtures flip (`N/A` is null, zero-padded codes are text); scenario and route tests pass |

A development build before 0.13.0 reports the last release's version
([findings](findings.md) G7). From 0.13.0 every stored report names its build
in `generator`, and each run records it as `versions.dataprof_build`.

## Upgrading a dependency

1. Install the candidate set in a fresh environment.
2. `reevaluate` retained runs under it. It records evidence only; old
   evaluations and the publication stay as they were.
3. Compare outcomes and gate evidence for runs with the same source digest,
   projection and policy digest.
4. Record changed behavior here; update `tests/test_compat.py` expectations.
