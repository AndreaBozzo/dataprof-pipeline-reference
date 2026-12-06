"""dataprof 0.15 acceptance: the checkpoint workflow end to end (issue #1).

Each test is one step of the scenario, run against the installed dataprof
build. Steps 2 (defects dataprof catches itself) and 8 (the GitHub Action) live
in ``test_scenarios.py`` and the ``acceptance`` workflow; the rest are here.
"""

from __future__ import annotations

import json

import dataprof
import pytest

from pipeline_reference import ledger
from pipeline_reference.contract import load_contract
from pipeline_reference.workflow import reevaluate, run_snapshot

CHANGE_RULES = {"max_row_count_drop", "max_null_percentage_increase", "max_quality_score_drop"}


def _checks(evaluation, table, codes=None):
    return [c for c in evaluation["gates"][table]["checks"] if codes is None or c["code"] in codes]


def _baseline_run(ws, run_id):
    baseline = ledger.latest_evaluation(ws.db, run_id)["detail"]["baseline"]
    return baseline["run_id"] if baseline else None


# -- step 1: first run, then later batches ------------------------------------


def test_first_batch_has_no_baseline_and_says_so(ws, snapshots):
    result = run_snapshot(ws, snapshots("healthy", "b1"))

    assert result.outcome == "accepted", result.lines
    evaluation = ledger.latest_evaluation(ws.db, result.run_id)
    assert evaluation["detail"]["baseline"] is None
    for table, gate in evaluation["gates"].items():
        assert gate.get("baseline_missing") is True, table
        assert {c["status"] for c in _checks(evaluation, table, CHANGE_RULES)} <= {
            "not_applicable"
        }, table


def test_later_batches_are_checked_against_the_last_accepted_one(ws, snapshots):
    first = run_snapshot(ws, snapshots("healthy", "b1"))
    second = run_snapshot(ws, snapshots("healthy", "b2", seed=7))
    third = run_snapshot(ws, snapshots("healthy", "b3", seed=9))

    assert [r.outcome for r in (first, second, third)] == ["accepted"] * 3
    # A pass promotes: each batch is measured against the one accepted before it.
    assert _baseline_run(ws, second.run_id) == first.run_id
    assert _baseline_run(ws, third.run_id) == second.run_id
    evaluation = ledger.latest_evaluation(ws.db, third.run_id)
    for table in ("customers", "orders"):
        decided = _checks(evaluation, table, CHANGE_RULES)
        assert decided and {c["status"] for c in decided} == {"passed"}, decided
        assert evaluation["gates"][table]["baseline"] is not None


def test_a_change_only_the_baseline_can_see_is_rejected(ws, snapshots):
    """1.9% guest orders is under the absolute 2% ceiling, but up from 0.5%."""
    run_snapshot(ws, snapshots("healthy", "b1"))

    result = run_snapshot(ws, snapshots("rising_guest_orders", "b2", seed=7))

    assert result.outcome == "rejected", result.lines
    evaluation = ledger.latest_evaluation(ws.db, result.run_id)
    failed = [
        (c["code"], c["column"]) for c in _checks(evaluation, "orders") if c["status"] == "failed"
    ]
    assert failed == [("max_null_percentage_increase", "customer_id")]


# -- step 3: partial evidence never passes --------------------------------------


def test_a_partial_profile_against_a_baseline_is_inconclusive_with_a_reason(ws, snapshots):
    run_snapshot(ws, snapshots("healthy", "b1"))

    result = run_snapshot(ws, snapshots("healthy", "b2", seed=7), max_rows=500)

    assert result.outcome == "inconclusive", result.lines
    evaluation = ledger.latest_evaluation(ws.db, result.run_id)
    unevaluated = [
        c
        for table in ("customers", "orders")
        for c in _checks(evaluation, table)
        if c["status"] == "not_evaluated"
    ]
    assert unevaluated
    assert all(c.get("reason") for c in unevaluated), unevaluated
    assert ledger.active(ws.db, "shop")[0] != result.run_id


# -- step 4: reload without a new decision --------------------------------------


def test_a_saved_report_reloaded_gives_the_same_verdict(ws, snapshots):
    first = run_snapshot(ws, snapshots("healthy", "b1"))
    second = run_snapshot(ws, snapshots("rising_guest_orders", "b2", seed=7))
    stored = ledger.latest_evaluation(ws.db, second.run_id)
    base = ledger.latest_evaluation(ws.db, first.run_id)
    policy = load_contract().policy["dataprof"]["orders"]["check"]

    exports = ws.exports
    report = dataprof.ProfileReport.load(
        exports / second.run_id / stored["evaluation_id"] / "orders.report.json"
    )
    baseline = dataprof.ProfileReport.load(
        exports / first.run_id / base["evaluation_id"] / "orders.report.json"
    )
    again = report.check(**policy, baseline=baseline).to_dict()

    def decided(gate):
        return [
            (c["code"], c.get("column"), c["status"], c.get("observed")) for c in gate["checks"]
        ]

    assert again["verdict"] == stored["gates"]["orders"]["verdict"] == "fail"
    assert decided(again) == decided(stored["gates"]["orders"])
    # The reference date the run was profiled at travels with the report.
    as_of = ledger.get_run(ws.db, second.run_id).manifest["as_of"]
    document = json.loads(report.to_json())
    assert document["quality"]["metrics"]["timeliness"]["clock"]["reference_date"] == as_of


# -- step 5: a failed or inconclusive run keeps the baseline --------------------


@pytest.mark.parametrize(
    ("scenario", "max_rows", "expected"),
    [("null_customer_ids", None, "rejected"), ("healthy", 500, "inconclusive")],
)
def test_a_run_that_does_not_pass_keeps_the_accepted_baseline(
    ws, snapshots, scenario, max_rows, expected
):
    first = run_snapshot(ws, snapshots("healthy", "b1"))
    bad = run_snapshot(ws, snapshots(scenario, "b2", seed=7), max_rows=max_rows)
    after = run_snapshot(ws, snapshots("healthy", "b3", seed=9))

    assert (bad.outcome, after.outcome) == (expected, "accepted"), after.lines
    assert _baseline_run(ws, bad.run_id) == first.run_id
    assert _baseline_run(ws, after.run_id) == first.run_id


def test_reevaluating_a_run_keeps_its_baseline(ws, snapshots):
    first = run_snapshot(ws, snapshots("healthy", "b1"))
    second = run_snapshot(ws, snapshots("healthy", "b2", seed=7))
    run_snapshot(ws, snapshots("healthy", "b3", seed=9))

    again = reevaluate(ws, second.run_id)

    assert again.outcome == "accepted", again.lines
    assert _baseline_run(ws, second.run_id) == first.run_id


# -- step 6: source identity ------------------------------------------------------


def test_each_verdict_names_the_data_it_describes(ws, snapshots):
    first = run_snapshot(ws, snapshots("healthy", "b1"))
    second = run_snapshot(ws, snapshots("healthy", "b2", seed=7))

    versions = set()
    for result in (first, second):
        run = ledger.get_run(ws.db, result.run_id)
        evaluation = ledger.latest_evaluation(ws.db, result.run_id)
        for table, gate in evaluation["gates"].items():
            assert gate["source_identity"] == {"version": f"sha256:{run.source_digest}"}, table
            reloaded = dataprof.ProfileReport.from_json(json.dumps(evaluation["reports"][table]))
            assert reloaded.source_identity == gate["source_identity"]
        versions.add(run.source_digest)
        # The gate names its baseline's data too.
        if result is second:
            reports = evaluation["gates"]["orders"]["baseline"]["reports"]
            base = ledger.get_run(ws.db, first.run_id)
            assert reports["a"]["source_identity"] == {"version": f"sha256:{base.source_digest}"}
    assert len(versions) == 2


# -- step 7: what the verdict covers and what changed -----------------------------


def test_the_score_names_the_columns_it_assessed(ws, snapshots):
    result = run_snapshot(ws, snapshots("healthy", "b1"))
    report = dataprof.ProfileReport.from_json(
        json.dumps(ledger.latest_evaluation(ws.db, result.run_id)["reports"]["orders"])
    )
    # Analyzed, nothing found: every business column was assessed by value.
    assert report.quality_columns_without_value_checks == []


def test_a_100x_amount_change_shows_in_the_comparison(ws, snapshots):
    run_snapshot(ws, snapshots("healthy", "b1"))

    result = run_snapshot(ws, snapshots("amount_in_cents", "b2", seed=7))

    assert result.outcome == "rejected", result.lines
    evaluation = ledger.latest_evaluation(ws.db, result.run_id)
    columns = evaluation["detail"]["changes"]["orders"]["columns"]
    amount = columns["amount"]["statistics"]
    assert amount["mean"]["b"] / amount["mean"]["a"] == pytest.approx(100, rel=0.05)
    assert amount["max"]["b"] / amount["max"]["a"] == pytest.approx(100, rel=0.05)
    assert columns["amount"]["null_pct_delta"] == 0.0
    assert columns["amount"]["fingerprint_changed"] is True
