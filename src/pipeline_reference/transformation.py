"""dbt transformation on top of the active publication, gated by dataprof.

The runner owns the workspace lock across dbt execution, dataprof mart checks,
and the atomic view swap on ``marts.*``. dbt reads ``published.*`` only and
writes to a fresh schema ``marts_<transformation_id>``; a rejected, inconclusive
or crashed build never replaces what consumers of ``marts.*`` read.
"""

from __future__ import annotations

import contextlib
import json
import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import dataprof
import duckdb

from . import faults, ledger
from .contract import DEFAULT_VERSION, identifier, load_contract
from .evaluate import ACCEPTED, INCONCLUSIVE, OPERATIONAL, REJECTED, VERDICTS, UnknownVerdict
from .source import file_sha256
from .workflow import (
    DONE,
    INPUT_ERROR,
    Result,
    Workspace,
    _check_line,
    _marts_status,
    _write_atomic,
    describe_error,
    export,
    versions,
)

DEFAULT_PROJECT = Path(__file__).parent / "transform"
MARTS = ("orders_enriched", "revenue_by_region")
#: Attempt schemas kept besides the live one, newest first, as evidence of
#: recent rejected or interrupted builds. Older ones are dropped after each
#: attempt; their reports and gates stay in ``control.transformations``.
KEEP_MART_ATTEMPTS = 2
_MARTS_SCHEMA = re.compile(r"^marts_t\d{8}t\d{6}_[0-9a-f]{6}$")


@dataclass(frozen=True)
class DbtOutcome:
    success: bool
    invocation_id: str | None
    manifest_digest: str | None
    run_results_digest: str | None
    results: list[dict[str, Any]]
    failed_tests: list[dict[str, Any]]
    errors: list[dict[str, Any]]
    exception: str | None


def _summarize_run_results(
    path: Path,
) -> tuple[str | None, list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    if not path.is_file():
        return None, [], [], []
    doc = json.loads(path.read_text(encoding="utf-8"))
    invocation_id = (doc.get("metadata") or {}).get("invocation_id")
    results: list[dict[str, Any]] = []
    failed_tests: list[dict[str, Any]] = []
    errors: list[dict[str, Any]] = []
    for item in doc.get("results") or []:
        unique_id = str(item.get("unique_id", ""))
        status = str(item.get("status", ""))
        entry = {
            "unique_id": unique_id,
            "status": status,
            "message": item.get("message"),
            "failures": item.get("failures"),
            "execution_time": item.get("execution_time"),
        }
        results.append(entry)
        if status in ("error", "runtime error"):
            errors.append(entry)
        elif status == "fail":
            if unique_id.startswith("test."):
                failed_tests.append(entry)
            else:
                errors.append(entry)
    return invocation_id, results, failed_tests, errors


def run_dbt_build(
    db_path: Path,
    project_dir: Path,
    marts_schema: str,
    target_path: Path,
    log_path: Path,
    *,
    publication_id: str,
    run_id: str,
) -> DbtOutcome:
    """Invoke ``dbt build`` in process against ``db_path`` and read ``run_results.json``."""
    identifier(marts_schema)
    identifier(publication_id)
    identifier(run_id)
    db_path = Path(db_path).resolve()
    project_dir = Path(project_dir).resolve()
    target_path = Path(target_path).resolve()
    log_path = Path(log_path).resolve()
    target_path.parent.mkdir(parents=True, exist_ok=True)
    log_path.mkdir(parents=True, exist_ok=True)

    from dbt.adapters.duckdb.connections import DuckDBConnectionManager
    from dbt.cli.main import dbtRunner

    overrides = {
        "PIPELINE_REFERENCE_DB_PATH": str(db_path),
        "PIPELINE_REFERENCE_MARTS_SCHEMA": marts_schema,
        "DO_NOT_TRACK": "1",
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
    }
    saved = {key: os.environ.get(key) for key in overrides}
    os.environ.update(overrides)
    try:
        args = [
            "build",
            "--project-dir",
            str(project_dir),
            "--profiles-dir",
            str(project_dir),
            "--target-path",
            str(target_path),
            "--log-path",
            str(log_path),
            "--no-version-check",
            "--no-send-anonymous-usage-stats",
            "--no-partial-parse",
            "--log-level",
            "none",
            "--log-level-file",
            "info",
            "--vars",
            json.dumps({"publication_id": publication_id, "run_id": run_id}),
        ]
        dbt_res = dbtRunner().invoke(args)
    finally:
        # The profile sets keep_open: false, which releases the file. This
        # covers a project copy (--project-dir) whose profile leaves it out
        # (duckdb/dbt-duckdb#616 documents both routes).
        DuckDBConnectionManager.close_all_connections()
        for key, previous in saved.items():
            if previous is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = previous

    manifest_path = target_path / "manifest.json"
    run_results_path = target_path / "run_results.json"
    manifest_digest = file_sha256(manifest_path) if manifest_path.is_file() else None
    run_results_digest = file_sha256(run_results_path) if run_results_path.is_file() else None
    invocation_id, results, failed_tests, errors = _summarize_run_results(run_results_path)
    exception = describe_error(dbt_res.exception) if dbt_res.exception is not None else None
    if dbt_res.success and run_results_digest is None and exception is None:
        exception = f"dbt build succeeded without writing {run_results_path}"
    success = (
        bool(dbt_res.success)
        and run_results_digest is not None
        and not errors
        and not failed_tests
        and exception is None
    )
    return DbtOutcome(
        success=success,
        invocation_id=invocation_id,
        manifest_digest=manifest_digest,
        run_results_digest=run_results_digest,
        results=results,
        failed_tests=failed_tests,
        errors=errors,
        exception=exception,
    )


def _validate_project(project: Path) -> str | None:
    if not (project / "dbt_project.yml").is_file():
        return f"{project}: missing dbt_project.yml"
    if not (project / "profiles.yml").is_file():
        return f"{project}: missing profiles.yml"
    for mart in MARTS:
        if not (project / "policies" / f"{mart}.json").is_file():
            return f"{project}: missing policies/{mart}.json"
    return None


def _load_hints(project: Path) -> dict[str, dict[str, Any]]:
    path = project / "policies" / "hints.json"
    if not path.is_file():
        return {}
    raw = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError(f"{path}: hints must be a JSON object keyed by mart name")
    return raw


def _replace_mart_views(conn: duckdb.DuckDBPyConnection, marts_schema: str) -> None:
    schema = identifier(marts_schema)
    for index, mart in enumerate(MARTS):
        name = identifier(mart)
        conn.execute(f"CREATE OR REPLACE VIEW marts.{name} AS SELECT * FROM {schema}.{name}")
        if index == 0:
            faults.raise_at("between_mart_views")


def _gate_marts(
    conn: duckdb.DuckDBPyConnection,
    project: Path,
    marts_schema: str,
    *,
    publication_id: str,
    reference_date: str | None,
    baseline_reports: dict[str, Any] | None,
    max_rows: int | None = None,
) -> tuple[dict[str, str], dict[str, Any], dict[str, Any], dict[str, Any], str]:
    hints_by_mart = _load_hints(project)
    policy_digests: dict[str, str] = {}
    reports: dict[str, Any] = {}
    gates: dict[str, Any] = {}
    changes: dict[str, Any] = {}

    for mart in MARTS:
        policy_path = project / "policies" / f"{mart}.json"
        policy_digests[mart] = file_sha256(policy_path)
        relation = conn.sql(f"SELECT * FROM {identifier(marts_schema)}.{identifier(mart)}")
        report = dataprof.profile(
            relation,
            name=f"{marts_schema}.{mart}",
            max_rows=max_rows,
            reference_date=reference_date,
            source_version=publication_id,
            **hints_by_mart.get(mart, {}),
        )
        base_doc = baseline_reports.get(mart) if baseline_reports else None
        base_report = (
            dataprof.ProfileReport.from_json(json.dumps(base_doc)) if base_doc is not None else None
        )
        gate = report.check(
            policy=policy_path,
            baseline=base_report,
            allow_missing_baseline=base_report is None,
        )
        if gate.verdict not in VERDICTS:
            raise UnknownVerdict(f"{mart}: dataprof verdict {gate.verdict!r}")
        if base_report is not None:
            changes[mart] = base_report.compare(report)
        reports[mart] = json.loads(report.to_json())
        gates[mart] = gate.to_dict()

    verdicts = {mart: gate["verdict"] for mart, gate in gates.items()}
    if "fail" in verdicts.values():
        outcome = REJECTED
    elif "inconclusive" in verdicts.values():
        outcome = INCONCLUSIVE
    else:
        outcome = ACCEPTED
    return policy_digests, reports, gates, changes, outcome


def _format_gates(gates: dict[str, Any]) -> list[str]:
    lines: list[str] = []
    for mart, gate in gates.items():
        lines.append(f"  dataprof {mart}: {gate['verdict']}")
        lines.extend(_check_line(check) for check in gate["checks"])
    return lines


def _record_attempt(
    ws: Workspace,
    transformation_id: str,
    *,
    dataset_group: str,
    run_id: str,
    publication_id: str,
    marts_schema: str,
    outcome: str,
    runtime: dict[str, Any],
    dbt_outcome: DbtOutcome | None = None,
    detail: dict[str, Any] | None = None,
) -> bool:
    try:
        ws.db.begin()
        ledger.insert_transformation(
            ws.db,
            transformation_id,
            dataset_group=dataset_group,
            run_id=run_id,
            publication_id=publication_id,
            marts_schema=marts_schema,
            outcome=outcome,
            versions=runtime,
            dbt_invocation_id=dbt_outcome.invocation_id if dbt_outcome else None,
            manifest_digest=dbt_outcome.manifest_digest if dbt_outcome else None,
            run_results_digest=dbt_outcome.run_results_digest if dbt_outcome else None,
            dbt_results=dbt_outcome.results if dbt_outcome else None,
            live_marts_schema=None,
            detail=detail,
        )
        ws.db.commit()
        return True
    except Exception:
        with contextlib.suppress(Exception):
            ws.db.rollback()
        return False


def prune_mart_schemas(
    conn: duckdb.DuckDBPyConnection, group: str, keep: int = KEEP_MART_ATTEMPTS
) -> list[str]:
    """Drop attempt schemas that are neither live nor among the ``keep`` newest others.

    Schemas are found in the catalog, not the ledger, so an attempt that crashed
    before it was recorded is covered too. Transformation IDs start with their
    UTC timestamp, so name order is time order. Returns the dropped names.
    """
    if keep < 0:
        raise ValueError("keep must be zero or more")
    current = ledger.active_marts(conn, group)
    live = None
    if current is not None:
        record = ledger.transformation(conn, current[0])
        if record is None:
            # Without the live schema's name nothing can be pruned safely.
            raise LookupError(f"active marts name transformation {current[0]}, not in ledger")
        live = record["marts_schema"]
    names = sorted(
        (
            row[0]
            for row in conn.execute(
                "SELECT schema_name FROM information_schema.schemata "
                "WHERE catalog_name = current_database()"
            ).fetchall()
            if _MARTS_SCHEMA.match(row[0])
        ),
        reverse=True,
    )
    doomed = [name for name in names if name != live][keep:]
    if not doomed:
        return []
    conn.begin()
    try:
        for name in doomed:
            conn.execute(f"DROP SCHEMA {identifier(name)} CASCADE")
        faults.raise_at("during_mart_prune")
        conn.commit()
    except BaseException:
        conn.rollback()
        raise
    return doomed


def transform(
    ws: Workspace,
    project_dir: Path | None = None,
    *,
    keep: int = KEEP_MART_ATTEMPTS,
    max_rows: int | None = None,
    rebaseline: bool = False,
    reason: str | None = None,
) -> Result:
    """Build marts from the active publication with dbt, gate with dataprof, swap atomically.

    ``max_rows`` caps how many rows of each mart dataprof profiles; the
    ``full_source`` mart policies then stay inconclusive and nothing is
    swapped, as with ``run --profile-max-rows``. ``rebaseline`` gates the marts
    without the active marts' reports, as a first build is, for a deliberate
    change no baseline can judge (a new model or seed); rules about change are
    then not evaluated, and the attempt records the operator's ``reason``,
    which is required with it.

    After an attempt that built a schema, older attempt schemas are pruned (see
    ``prune_mart_schemas``); a pruning failure is reported and changes nothing
    about the attempt's outcome.
    """
    if rebaseline and not (reason or "").strip():
        raise ValueError("rebaseline needs a reason")
    if max_rows is not None and max_rows < 1:
        raise ValueError("max_rows must be at least 1")
    result = _transform(ws, project_dir, max_rows=max_rows, rebaseline=rebaseline, reason=reason)
    if result.transformation_id is None or result.outcome == DONE:
        return result
    try:
        export_transformation(ws, result.transformation_id)
    except Exception as exc:  # the ledger is authoritative; `export` can redo this
        result.lines.append(
            f"  warning: export failed ({describe_error(exc)}); "
            f"run `export {result.transformation_id}`"
        )
    group = load_contract(DEFAULT_VERSION).dataset_group
    try:
        dropped = prune_mart_schemas(ws.db, group, keep)
    except Exception as exc:
        result.lines.append(f"  warning: pruning old mart schemas failed ({describe_error(exc)})")
        return result
    if dropped:
        result.lines.append(f"pruned {len(dropped)} old mart schema(s): {', '.join(dropped)}")
    return result


def _transformation_summary(record: dict[str, Any]) -> list[str]:
    lines = [
        f"transformation {record['transformation_id']}  publication {record['publication_id']}  "
        f"run {record['run_id']}  schema {record['marts_schema']}"
    ]
    results = record.get("dbt_results") or []
    tests = [r for r in results if str(r.get("unique_id", "")).startswith("test.")]
    failed = [r for r in tests if r.get("status") == "fail"]
    errors = [r for r in results if r.get("status") in ("error", "runtime error")]
    if results:
        lines.append(f"  dbt: {len(tests) - len(failed)} of {len(tests)} tests passed")
    lines += [f"  dbt test FAILED {r['unique_id']}  failures {r.get('failures')}" for r in failed]
    lines += [f"  dbt error {r['unique_id']}: {r.get('message')}" for r in errors]
    detail = record.get("detail") or {}
    max_rows = (detail.get("profile_options") or {}).get("max_rows")
    if max_rows is not None:
        lines.append(f"  note: marts profiled with a cap of {max_rows} rows")
    if detail.get("rebaseline"):
        lines.append(f"  note: gated without a baseline (rebaseline): {detail.get('reason')}")
    lines += _format_gates(record.get("gates") or {})
    error = detail.get("error")
    if error:
        lines.append(f"  error: {error}")
    lines.append(f"outcome: {record['outcome']}")
    live = record.get("live_marts_schema")
    lines.append(f"marts: {'swapped to ' + live if live else 'not swapped'}")
    return lines


def export_transformation(ws: Workspace, transformation_id: str) -> Path:
    """Write the derived files of one transformation attempt; the ledger stays authoritative.

    They go beside dbt's own ``target/`` and ``logs/``: one report per mart,
    ``decision.json`` (the ledger row without the reports) and ``summary.txt``.
    """
    record = ledger.transformation(ws.db, transformation_id)
    if record is None:
        raise LookupError(f"no transformation {transformation_id}")
    out = ws.exports / "transformations" / transformation_id
    for mart, report in (record["reports"] or {}).items():
        _write_atomic(out / f"{mart}.report.json", json.dumps(report, indent=2) + "\n")
    decision = {k: v for k, v in record.items() if k != "reports"}
    decision["created_at"] = str(decision["created_at"])
    _write_atomic(out / "decision.json", json.dumps(decision, indent=2, sort_keys=True) + "\n")
    _write_atomic(out / "summary.txt", "\n".join(_transformation_summary(record)) + "\n")
    return out


def export_any(ws: Workspace, item_id: str) -> Result:
    """``export`` for a run ID (its evaluations) or a transformation ID."""
    if ledger.transformation(ws.db, item_id) is None:
        return export(ws, item_id)
    out = export_transformation(ws, item_id)
    return Result(DONE, [f"exported {out}"], transformation_id=item_id)


def _transform(
    ws: Workspace,
    project_dir: Path | None,
    *,
    max_rows: int | None,
    rebaseline: bool,
    reason: str | None,
) -> Result:
    contract = load_contract(DEFAULT_VERSION)
    group = contract.dataset_group
    current_pub = ledger.active(ws.db, group)
    if current_pub is None:
        return Result(
            INPUT_ERROR,
            ["input error: nothing has been published yet; run a batch before transforming"],
        )
    pub_run_id, pub_event_id = current_pub

    current_marts = ledger.active_marts(ws.db, group)
    if current_marts is not None and current_marts[1] == pub_event_id:
        return Result(
            DONE,
            [
                f"marts are already current for publication {pub_event_id} "
                f"(transformation {current_marts[0]})",
                *_marts_status(ws, contract),
            ],
            pub_run_id,
            pub_event_id,
            current_marts[0],
        )

    project = Path(project_dir) if project_dir is not None else DEFAULT_PROJECT
    problem = _validate_project(project)
    if problem is not None:
        return Result(INPUT_ERROR, [f"input error: {problem}"])

    pub_run = ledger.get_run(ws.db, pub_run_id)
    base_record = (
        ledger.transformation(ws.db, current_marts[0]) if current_marts is not None else None
    )
    if rebaseline:
        base_record = None
    baseline_reports = (base_record.get("reports") or None) if base_record is not None else None
    baseline_info = (
        {
            "transformation_id": base_record["transformation_id"],
            "publication_id": base_record["publication_id"],
            "run_id": base_record["run_id"],
        }
        if base_record is not None
        else None
    )

    transformation_id = ledger.new_id("t")
    marts_schema = f"marts_{transformation_id}"
    artifact_dir = ws.exports / "transformations" / transformation_id
    target_path = artifact_dir / "target"
    log_path = artifact_dir / "logs"
    runtime = versions()

    header = [
        f"transformation {transformation_id}  publication {pub_event_id}  "
        f"run {pub_run_id}  schema {marts_schema}"
    ]

    with ws.yield_connection() as db_path:
        dbt_outcome = run_dbt_build(
            db_path,
            project,
            marts_schema,
            target_path,
            log_path,
            publication_id=pub_event_id,
            run_id=pub_run_id,
        )

    base_detail: dict[str, Any] = {
        "project_dir": str(project),
        "target_path": str(target_path),
        "baseline": baseline_info,
        "profile_options": {"max_rows": max_rows},
        "rebaseline": rebaseline,
        "reason": reason,
    }
    notes = []
    if max_rows is not None:
        notes.append(f"  note: marts profiled with a cap of {max_rows} rows")
    if rebaseline:
        notes.append(f"  note: gated without a baseline (rebaseline): {reason}")

    if dbt_outcome.exception is not None or dbt_outcome.errors:
        error_lines = []
        if dbt_outcome.exception:
            error_lines.append(f"  dbt error: {dbt_outcome.exception}")
        for entry in dbt_outcome.errors:
            error_lines.append(f"  dbt error {entry['unique_id']}: {entry['message']}")
        detail = {**base_detail, "errors": dbt_outcome.errors, "exception": dbt_outcome.exception}
        recorded = _record_attempt(
            ws,
            transformation_id,
            dataset_group=group,
            run_id=pub_run_id,
            publication_id=pub_event_id,
            marts_schema=marts_schema,
            outcome=OPERATIONAL,
            runtime=runtime,
            dbt_outcome=dbt_outcome,
            detail=detail,
        )
        lines = header + error_lines + [f"outcome: {OPERATIONAL}", *_marts_status(ws, contract)]
        if not recorded:
            lines.append("  the error could not be recorded in the ledger")
        return Result(OPERATIONAL, lines, pub_run_id, pub_event_id, transformation_id)

    if dbt_outcome.failed_tests:
        test_lines = [
            f"  dbt test FAILED {entry['unique_id']}  failures {entry['failures']}"
            for entry in dbt_outcome.failed_tests
        ]
        detail = {**base_detail, "failed_tests": dbt_outcome.failed_tests}
        _record_attempt(
            ws,
            transformation_id,
            dataset_group=group,
            run_id=pub_run_id,
            publication_id=pub_event_id,
            marts_schema=marts_schema,
            outcome=REJECTED,
            runtime=runtime,
            dbt_outcome=dbt_outcome,
            detail=detail,
        )
        lines = header + test_lines + [f"outcome: {REJECTED}", *_marts_status(ws, contract)]
        return Result(REJECTED, lines, pub_run_id, pub_event_id, transformation_id)

    if not dbt_outcome.success:
        detail = {**base_detail, "error": "dbt build reported failure without error nodes"}
        _record_attempt(
            ws,
            transformation_id,
            dataset_group=group,
            run_id=pub_run_id,
            publication_id=pub_event_id,
            marts_schema=marts_schema,
            outcome=OPERATIONAL,
            runtime=runtime,
            dbt_outcome=dbt_outcome,
            detail=detail,
        )
        lines = (
            header
            + ["  dbt error: build reported failure without error nodes"]
            + [f"outcome: {OPERATIONAL}", *_marts_status(ws, contract)]
        )
        return Result(OPERATIONAL, lines, pub_run_id, pub_event_id, transformation_id)

    faults.crash("crash_after_dbt")

    conn = ws.db
    conn.begin()
    try:
        policy_digests, reports, gates, changes, outcome = _gate_marts(
            conn,
            project,
            marts_schema,
            publication_id=pub_event_id,
            reference_date=pub_run.manifest.get("as_of"),
            baseline_reports=baseline_reports,
            max_rows=max_rows,
        )
        live_schema: str | None = None
        if outcome == ACCEPTED:
            _replace_mart_views(conn, marts_schema)
            live_schema = marts_schema
        ledger.insert_transformation(
            conn,
            transformation_id,
            dataset_group=group,
            run_id=pub_run_id,
            publication_id=pub_event_id,
            marts_schema=marts_schema,
            outcome=outcome,
            versions=runtime,
            dbt_invocation_id=dbt_outcome.invocation_id,
            manifest_digest=dbt_outcome.manifest_digest,
            run_results_digest=dbt_outcome.run_results_digest,
            dbt_results=dbt_outcome.results,
            policy_digests=policy_digests,
            reports=reports,
            gates=gates,
            live_marts_schema=live_schema,
            detail={**base_detail, "changes": changes},
        )
        if outcome == ACCEPTED:
            ledger.set_active_marts(conn, group, transformation_id, pub_event_id)
        faults.crash("crash_before_mart_commit")
        conn.commit()
    except Exception as exc:
        conn.rollback()
        detail = {**base_detail, "error": describe_error(exc)}
        recorded = _record_attempt(
            ws,
            transformation_id,
            dataset_group=group,
            run_id=pub_run_id,
            publication_id=pub_event_id,
            marts_schema=marts_schema,
            outcome=OPERATIONAL,
            runtime=runtime,
            dbt_outcome=dbt_outcome,
            detail=detail,
        )
        lines = header + [f"operational error during transform: {describe_error(exc)}"]
        if not recorded:
            lines.append("  the error could not be recorded in the ledger")
        lines += _marts_status(ws, contract)
        return Result(OPERATIONAL, lines, pub_run_id, pub_event_id, transformation_id)

    dbt_tests = [r for r in dbt_outcome.results if r["unique_id"].startswith("test.")]
    lines = (
        header
        + [f"  dbt: {len(dbt_tests)} tests passed"]
        + notes
        + _format_gates(gates)
        + [f"outcome: {outcome}", *_marts_status(ws, contract)]
    )
    return Result(outcome, lines, pub_run_id, pub_event_id, transformation_id)
