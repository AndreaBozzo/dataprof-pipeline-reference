"""dbt marts layer: handover, dataprof mart gates, atomic swap, and crash recovery."""

from __future__ import annotations

import json
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
from conftest import CUSTOMERS, ORDERS, cli

from pipeline_reference import faults, ledger, scenarios, transformation
from pipeline_reference.__main__ import generate
from pipeline_reference.transformation import DEFAULT_PROJECT, run_dbt_build, transform
from pipeline_reference.workflow import Workspace, rollback, run_snapshot, status


def _marts_state(ws: Workspace) -> dict:
    conn = ws.db
    return {
        "active_marts": ledger.active_marts(conn, "shop"),
        "views": conn.execute(
            "SELECT view_name, sql FROM duckdb_views() WHERE schema_name = 'marts' "
            "ORDER BY view_name"
        ).fetchall(),
    }


def _mart_view_targets(ws: Workspace) -> set[str]:
    found = set()
    for _, sql in _marts_state(ws)["views"]:
        found.update(part.split(".")[0].strip('"') for part in sql.split() if "marts_" in part)
    return found


def _make_snapshot(root: Path, scenario: str, batch_id: str, seed: int = scenarios.SEED) -> Path:
    return generate(
        scenario, root / batch_id, batch_id, seed=seed, customers=CUSTOMERS, orders=ORDERS
    )


def _copy_project(dest: Path) -> Path:
    shutil.copytree(DEFAULT_PROJECT, dest)
    return dest


@pytest.fixture(scope="module")
def built_workspace(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """One healthy ``run --transform`` workspace shared (or cloned) across tests."""
    root = tmp_path_factory.mktemp("built_transform")
    ws_path = root / "ws"
    snap = _make_snapshot(root / "inputs", "healthy", "b1", seed=scenarios.SEED)
    proc = cli(ws_path, "run", "--snapshot", str(snap), "--transform")
    assert proc.returncode == 0, proc.stdout + proc.stderr
    return ws_path


@pytest.fixture
def cloned_ws_path(built_workspace: Path, tmp_path: Path) -> Path:
    dest = tmp_path / "ws"
    shutil.copytree(built_workspace, dest)
    return dest


def test_healthy_run_transform_populates_marts_and_ledger(built_workspace: Path):
    with Workspace(built_workspace) as ws:
        active_pub = ledger.active(ws.db, "shop")
        active_marts = ledger.active_marts(ws.db, "shop")
        assert active_pub is not None
        assert active_marts is not None
        pub_run_id, pub_event_id = active_pub
        trans_id, marts_pub_id = active_marts
        assert marts_pub_id == pub_event_id

        record = ledger.transformation(ws.db, trans_id)
        assert record["outcome"] == "accepted"
        assert record["run_id"] == pub_run_id
        assert record["publication_id"] == pub_event_id
        assert record["live_marts_schema"] == record["marts_schema"]
        assert record["dbt_invocation_id"]
        assert record["manifest_digest"]
        assert record["run_results_digest"]
        assert set(record["policy_digests"]) == {"orders_enriched", "revenue_by_region"}
        assert set(record["reports"]) == {"orders_enriched", "revenue_by_region"}
        assert {m: g["verdict"] for m, g in record["gates"].items()} == {
            "orders_enriched": "pass",
            "revenue_by_region": "pass",
        }
        # dataprof reports name the publication event as source_version.
        for mart in ("orders_enriched", "revenue_by_region"):
            assert record["gates"][mart]["source_identity"] == {"version": pub_event_id}

        # marts.* views point at this transformation's schema, and every row names the publication.
        assert _mart_view_targets(ws) == {record["marts_schema"]}
        assert ws.db.execute("SELECT count(*) FROM marts.orders_enriched").fetchone()[0] == ORDERS
        assert ws.db.execute(
            "SELECT DISTINCT publication_id FROM marts.orders_enriched"
        ).fetchall() == [(pub_event_id,)]
        assert ws.db.execute(
            "SELECT DISTINCT publication_id FROM marts.revenue_by_region"
        ).fetchall() == [(pub_event_id,)]

        # dbt artifacts live inside the workspace, never inside the package folder.
        target_dir = built_workspace / "exports" / "transformations" / trans_id / "target"
        assert (target_dir / "manifest.json").is_file()
        assert (target_dir / "run_results.json").is_file()
        assert not (DEFAULT_PROJECT / "target").exists()
        assert not (DEFAULT_PROJECT / "logs").exists()

        st = status(ws)
        assert any("current" in line and trans_id in line for line in st.lines), st.lines


def test_transform_without_publication_is_input_error(ws):
    result = transform(ws)
    assert result.outcome == "input_error"
    assert result.exit_code == 3
    assert "nothing has been published" in result.lines[0]
    assert ledger.transformations(ws.db, "shop") == []


def test_transform_when_already_current_does_not_rebuild(cloned_ws_path: Path):
    with Workspace(cloned_ws_path) as ws:
        before_count = len(ledger.transformations(ws.db, "shop"))
        before_marts = _marts_state(ws)

        result = transform(ws)

        assert result.outcome == "done"
        assert result.exit_code == 0
        assert "already current" in result.lines[0]
        assert len(ledger.transformations(ws.db, "shop")) == before_count
        assert _marts_state(ws) == before_marts


def test_unmapped_country_passes_ingest_and_dbt_rejected_by_dataprof_then_repaired(
    cloned_ws_path: Path, tmp_path: Path
):
    with Workspace(cloned_ws_path) as ws:
        prev_pub = ledger.active(ws.db, "shop")
        before_marts = _marts_state(ws)

    snap = _make_snapshot(tmp_path / "inputs", "unmapped_country", "b2", seed=scenarios.SEED + 1)
    proc = cli(cloned_ws_path, "run", "--snapshot", str(snap), "--transform")

    # Ingestion accepted and published, transform rejected -> CLI exits with transform's code (1).
    assert proc.returncode == 1, proc.stdout + proc.stderr
    with Workspace(cloned_ws_path) as ws:
        new_pub = ledger.active(ws.db, "shop")
        assert new_pub != prev_pub
        # Marts did not move: still on previous publication.
        assert _marts_state(ws) == before_marts
        assert ledger.active_marts(ws.db, "shop")[1] == prev_pub[1]

        rejected = ledger.transformations(ws.db, "shop")[-1]
        assert rejected["outcome"] == "rejected"
        assert rejected["publication_id"] == new_pub[1]
        assert rejected["live_marts_schema"] is None
        # All dbt tests passed; dataprof rejected on region nulls.
        dbt_tests = [r for r in rejected["dbt_results"] if r["unique_id"].startswith("test.")]
        assert dbt_tests and all(r["status"] == "pass" for r in dbt_tests)
        failed_checks = [
            (mart, c["code"], c.get("column"))
            for mart, gate in rejected["gates"].items()
            for c in gate["checks"]
            if c["status"] == "failed"
        ]
        assert ("orders_enriched", "max_null_count", "region") in failed_checks
        assert ("revenue_by_region", "max_null_count", "region") in failed_checks

        # Status reports the lag.
        st = status(ws)
        assert any("lags active publication" in line for line in st.lines), st.lines

        # Repair the seed in a project copy and transform again.
        repaired_project = _copy_project(tmp_path / "repaired_project")
        seed = repaired_project / "seeds" / "country_regions.csv"
        seed.write_text(seed.read_text(encoding="utf-8") + "PT,iberia\n", encoding="utf-8")

        repaired = transform(ws, project_dir=repaired_project)
        assert repaired.outcome == "accepted", repaired.lines
        assert ledger.active_marts(ws.db, "shop") == (repaired.transformation_id, new_pub[1])
        live = ledger.transformation(ws.db, repaired.transformation_id)
        assert _mart_view_targets(ws) == {live["marts_schema"]}
        assert ws.db.execute(
            "SELECT DISTINCT publication_id FROM marts.orders_enriched"
        ).fetchall() == [(new_pub[1],)]
        # Comparison against the previous accepted marts was recorded.
        assert set(live["detail"]["changes"]) == {"orders_enriched", "revenue_by_region"}


def test_fan_out_seed_rejected_by_dbt_unique_test_marts_unchanged(
    cloned_ws_path: Path, tmp_path: Path
):
    with Workspace(cloned_ws_path) as ws:
        before_marts = _marts_state(ws)
        snap = _make_snapshot(tmp_path / "inputs", "healthy", "b2", seed=scenarios.SEED + 2)
        assert run_snapshot(ws, snap).outcome == "accepted"

        bad_project = _copy_project(tmp_path / "fanout_project")
        seed = bad_project / "seeds" / "country_regions.csv"
        seed.write_text(seed.read_text(encoding="utf-8") + "DE,dach\n", encoding="utf-8")

        result = transform(ws, project_dir=bad_project)

        assert result.outcome == "rejected", result.lines
        assert result.exit_code == 1
        assert _marts_state(ws) == before_marts
        record = ledger.transformation(ws.db, result.transformation_id)
        assert record["outcome"] == "rejected"
        assert record["live_marts_schema"] is None
        assert record["gates"] is None
        failed_ids = [t["unique_id"] for t in record["detail"]["failed_tests"]]
        assert any("unique_orders_enriched_order_id" in uid for uid in failed_ids), failed_ids
        summary = ws.exports / "transformations" / result.transformation_id / "summary.txt"
        text = summary.read_text(encoding="utf-8")
        assert "dbt test FAILED test.shop_marts.unique_orders_enriched_order_id" in text, text
        assert "outcome: rejected" in text


def test_active_publication_hook_rejects_mismatched_var(cloned_ws_path: Path, tmp_path: Path):
    """Call ``run_dbt_build`` directly with a ``publication_id`` var that does not match active."""
    with Workspace(cloned_ws_path) as ws:
        active_pub = ledger.active(ws.db, "shop")
        assert active_pub is not None
        pub_run_id, _ = active_pub
        with ws.yield_connection() as db_path:
            outcome = run_dbt_build(
                db_path,
                DEFAULT_PROJECT,
                "marts_hook_mismatch",
                tmp_path / "target",
                tmp_path / "logs",
                publication_id="p_wrong_event",
                run_id=pub_run_id,
            )

    assert not outcome.success
    assert outcome.errors or outcome.exception
    combined = (outcome.exception or "") + " ".join(str(e.get("message")) for e in outcome.errors)
    assert "active publication mismatch" in combined, combined


def test_fault_between_mart_views_leaves_marts_unchanged(
    cloned_ws_path: Path, tmp_path: Path, monkeypatch
):
    with Workspace(cloned_ws_path) as ws:
        before_marts = _marts_state(ws)
        snap = _make_snapshot(tmp_path / "inputs", "healthy", "b2", seed=scenarios.SEED + 3)
        assert run_snapshot(ws, snap).outcome == "accepted"

        monkeypatch.setenv(faults.VARIABLE, "between_mart_views")
        result = transform(ws)

        assert result.outcome == "operational_error", result.lines
        assert result.exit_code == 3
        assert _marts_state(ws) == before_marts
        record = ledger.transformation(ws.db, result.transformation_id)
        assert record["outcome"] == "operational_error"
        assert record["live_marts_schema"] is None


def test_crash_after_dbt_recovers_with_fresh_schema_and_ignores_leftover(
    cloned_ws_path: Path, tmp_path: Path
):
    snap = _make_snapshot(tmp_path / "inputs", "healthy", "b2", seed=scenarios.SEED + 4)
    assert cli(cloned_ws_path, "run", "--snapshot", str(snap)).returncode == 0
    with Workspace(cloned_ws_path) as ws:
        before_marts = _marts_state(ws)
        before_schemas = {
            r[0]
            for r in ws.db.execute(
                "SELECT schema_name FROM information_schema.schemata "
                "WHERE schema_name LIKE 'marts_%'"
            ).fetchall()
        }

    crashed = cli(cloned_ws_path, "transform", fault="crash_after_dbt")
    assert crashed.returncode == faults.CRASH_EXIT

    with Workspace(cloned_ws_path) as ws:
        assert _marts_state(ws) == before_marts
        after_crash_schemas = {
            r[0]
            for r in ws.db.execute(
                "SELECT schema_name FROM information_schema.schemata "
                "WHERE schema_name LIKE 'marts_%'"
            ).fetchall()
        }
        leftover = after_crash_schemas - before_schemas
        assert len(leftover) == 1

    recovered = cli(cloned_ws_path, "transform")
    assert recovered.returncode == 0, recovered.stdout + recovered.stderr
    with Workspace(cloned_ws_path) as ws:
        pub_event = ledger.active(ws.db, "shop")[1]
        active_marts = ledger.active_marts(ws.db, "shop")
        assert active_marts is not None
        trans_id, marts_pub = active_marts
        assert marts_pub == pub_event
        live_schema = ledger.transformation(ws.db, trans_id)["marts_schema"]
        assert live_schema not in leftover
        assert _mart_view_targets(ws) == {live_schema}


def test_rollback_shows_marts_lag_until_transform_rebuilds(cloned_ws_path: Path, tmp_path: Path):
    with Workspace(cloned_ws_path) as ws:
        first_pub = ledger.active(ws.db, "shop")[1]
        snap = _make_snapshot(tmp_path / "inputs", "healthy", "b2", seed=scenarios.SEED + 5)
        assert run_snapshot(ws, snap).outcome == "accepted"
        assert transform(ws).outcome == "accepted"

        rolled = rollback(ws, first_pub, "check lag after rollback")
        assert rolled.outcome == "done"
        st = status(ws)
        assert any("lags active publication" in line for line in st.lines), st.lines

        rebuilt = transform(ws)
        assert rebuilt.outcome == "accepted", rebuilt.lines
        assert ledger.active_marts(ws.db, "shop")[1] == rolled.event_id


def test_unknown_mart_verdict_is_operational_error(
    cloned_ws_path: Path, tmp_path: Path, monkeypatch
):
    class Gate:
        verdict = "maybe"

    real_profile = transformation.dataprof.profile

    def profile(*args, **kwargs):
        report = real_profile(*args, **kwargs)
        report.check = lambda **_: Gate()  # ty: ignore[invalid-assignment]  # a test double
        return report

    with Workspace(cloned_ws_path) as ws:
        before_marts = _marts_state(ws)
        snap = _make_snapshot(tmp_path / "inputs", "healthy", "b2", seed=scenarios.SEED + 6)
        assert run_snapshot(ws, snap).outcome == "accepted"

        monkeypatch.setattr(transformation.dataprof, "profile", profile)
        result = transform(ws)

        assert result.outcome == "operational_error", result.lines
        assert "UnknownVerdict" in "\n".join(result.lines)
        assert _marts_state(ws) == before_marts


def _mart_schemas(ws: Workspace) -> set[str]:
    return {
        r[0]
        for r in ws.db.execute(
            "SELECT schema_name FROM information_schema.schemata WHERE schema_name LIKE 'marts%'"
        ).fetchall()
    }


# Older than any real attempt; names shaped like transformation IDs.
FAKE_ATTEMPTS = (
    "marts_t20000101t000000_00000a",
    "marts_t20000102t000000_00000b",
    "marts_t20000103t000000_00000c",
)


def _plant(ws: Workspace, *names: str) -> None:
    for name in (*names, "marts_notes"):
        ws.db.execute(f"CREATE SCHEMA {name}")
        ws.db.execute(f"CREATE TABLE {name}.t AS SELECT 1 AS x")


def test_transform_prunes_old_mart_schemas_and_keeps_live_and_newest(
    cloned_ws_path: Path, tmp_path: Path
):
    with Workspace(cloned_ws_path) as ws:
        first_live = ledger.transformation(ws.db, ledger.active_marts(ws.db, "shop")[0])[
            "marts_schema"
        ]
        _plant(ws, *FAKE_ATTEMPTS)
        snap = _make_snapshot(tmp_path / "inputs", "healthy", "b2", seed=scenarios.SEED + 7)
        assert run_snapshot(ws, snap).outcome == "accepted"

        result = transform(ws)

        assert result.outcome == "accepted", result.lines
        live = ledger.transformation(ws.db, result.transformation_id)["marts_schema"]
        # Kept: live, then the two newest others (the previous live one and the
        # newest fake); the schema outside the name pattern is never touched.
        assert _mart_schemas(ws) == {"marts", "marts_notes", live, first_live, FAKE_ATTEMPTS[2]}
        assert any("pruned 2 old mart schema(s)" in line for line in result.lines), result.lines
        assert _mart_view_targets(ws) == {live}
        assert ws.db.execute("SELECT count(*) FROM marts.orders_enriched").fetchone() == (ORDERS,)


def test_prune_failure_keeps_every_schema_and_the_outcome(
    cloned_ws_path: Path, tmp_path: Path, monkeypatch
):
    with Workspace(cloned_ws_path) as ws:
        _plant(ws, *FAKE_ATTEMPTS)
        snap = _make_snapshot(tmp_path / "inputs", "healthy", "b2", seed=scenarios.SEED + 8)
        assert run_snapshot(ws, snap).outcome == "accepted"

        monkeypatch.setenv(faults.VARIABLE, "during_mart_prune")
        result = transform(ws)

        assert result.outcome == "accepted", result.lines
        assert any("pruning old mart schemas failed" in line for line in result.lines)
        assert set(FAKE_ATTEMPTS) <= _mart_schemas(ws)


def test_each_attempt_exports_its_files_and_export_rewrites_them(
    cloned_ws_path: Path, tmp_path: Path
):
    with Workspace(cloned_ws_path) as ws:
        snap = _make_snapshot(
            tmp_path / "inputs", "unmapped_country", "b2", seed=scenarios.SEED + 9
        )
        assert run_snapshot(ws, snap).outcome == "accepted"
        result = transform(ws)
        assert result.outcome == "rejected", result.lines
        tid = result.transformation_id
        out = ws.exports / "transformations" / tid

    names = [
        "decision.json",
        "orders_enriched.report.json",
        "revenue_by_region.report.json",
        "summary.txt",
    ]
    written = {name: (out / name).read_bytes() for name in names}
    summary = written["summary.txt"].decode()
    assert "FAILED        max_null_count region" in summary, summary
    assert "marts: not swapped" in summary
    decision = json.loads(written["decision.json"])
    assert decision["outcome"] == "rejected" and "reports" not in decision
    report = json.loads(written["orders_enriched.report.json"])
    assert report["source_identity"] == {"version": decision["publication_id"]}

    for name in names:
        (out / name).unlink()
    exported = cli(cloned_ws_path, "export", tid)
    assert exported.returncode == 0, exported.stdout + exported.stderr
    assert {name: (out / name).read_bytes() for name in names} == written
    # dbt's own artifacts stay where dbt wrote them.
    assert (out / "target" / "run_results.json").is_file()


def _without_gbp(dest: Path) -> Path:
    """A deliberate model change: orders_enriched stops carrying GBP orders (a third)."""
    project = _copy_project(dest)
    model = project / "models" / "orders_enriched.sql"
    model.write_text(
        model.read_text(encoding="utf-8").rstrip("\n") + "\nwhere o.currency <> 'GBP'\n",
        encoding="utf-8",
    )
    return project


def test_rebaseline_accepts_a_deliberate_mart_change_the_baseline_rejects(
    cloned_ws_path: Path, tmp_path: Path
):
    with Workspace(cloned_ws_path) as ws:
        before_marts = _marts_state(ws)
        snap = _make_snapshot(tmp_path / "inputs", "healthy", "b2", seed=scenarios.SEED + 10)
        assert run_snapshot(ws, snap).outcome == "accepted"
        project = _without_gbp(tmp_path / "no_gbp")

        judged = transform(ws, project_dir=project)
        assert judged.outcome == "rejected", judged.lines
        assert any("FAILED" in line and "max_row_count_drop" in line for line in judged.lines)
        assert _marts_state(ws) == before_marts

        rebased = transform(ws, project_dir=project, rebaseline=True, reason="GBP leaves the mart")
        assert rebased.outcome == "accepted", rebased.lines
        record = ledger.transformation(ws.db, rebased.transformation_id)
        assert record["detail"]["rebaseline"] is True
        assert record["detail"]["baseline"] is None
        assert record["detail"]["reason"] == "GBP leaves the mart"
        assert ledger.active_marts(ws.db, "shop")[0] == rebased.transformation_id
        summary = ws.exports / "transformations" / rebased.transformation_id / "summary.txt"
        text = summary.read_text(encoding="utf-8")
        assert "gated without a baseline (rebaseline): GBP leaves the mart" in text


def test_profile_cap_leaves_marts_inconclusive_and_unchanged(cloned_ws_path: Path, tmp_path: Path):
    with Workspace(cloned_ws_path) as ws:
        before_marts = _marts_state(ws)
        snap = _make_snapshot(tmp_path / "inputs", "healthy", "b2", seed=scenarios.SEED + 11)
        assert run_snapshot(ws, snap).outcome == "accepted"

        result = transform(ws, max_rows=100)

        assert result.outcome == "inconclusive", result.lines
        assert result.exit_code == 2
        assert _marts_state(ws) == before_marts
        record = ledger.transformation(ws.db, result.transformation_id)
        assert record["detail"]["profile_options"] == {"max_rows": 100}
        assert record["live_marts_schema"] is None


def test_rebaseline_without_reason_is_a_usage_error(cloned_ws_path: Path):
    proc = cli(cloned_ws_path, "transform", "--rebaseline")
    assert proc.returncode == 3
    assert "--rebaseline needs --reason" in proc.stderr
    with Workspace(cloned_ws_path) as ws:
        assert len(ledger.transformations(ws.db, "shop")) == 1


def test_bundled_profile_releases_the_database_file_without_the_fallback(
    cloned_ws_path: Path, tmp_path: Path, monkeypatch
):
    """keep_open: false alone lets another process write the file after dbt returns."""
    from dbt.adapters.duckdb.connections import DuckDBConnectionManager

    monkeypatch.setattr(
        DuckDBConnectionManager, "close_all_connections", classmethod(lambda cls: None)
    )
    with Workspace(cloned_ws_path) as ws:
        active = ledger.active(ws.db, "shop")
        assert active is not None
        pub_run, pub_event = active
        with ws.yield_connection() as db_path:
            outcome = run_dbt_build(
                db_path,
                DEFAULT_PROJECT,
                "marts_t20000101t000000_00000f",
                tmp_path / "target",
                tmp_path / "logs",
                publication_id=pub_event,
                run_id=pub_run,
            )
            assert outcome.success, outcome
            other = subprocess.run(
                [sys.executable, "-c", f"import duckdb; duckdb.connect(r'{db_path}').close()"],
                capture_output=True,
                text=True,
            )
            assert other.returncode == 0, other.stderr
