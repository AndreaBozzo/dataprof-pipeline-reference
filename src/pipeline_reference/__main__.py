"""Command line: ``python -m pipeline_reference <command>``.

Exit codes: 0 accepted or done, 1 rejected, 2 inconclusive, 3 operational,
input or stale-target error. These are this project's codes, not dataprof's.
"""

from __future__ import annotations

import argparse
import shutil
import sys
import tempfile
from collections.abc import Sequence
from pathlib import Path

import yaml

from . import scenarios
from .contract import DEFAULT_VERSION, load_contract
from .source import as_of_for, read_manifest, verify, write_snapshot
from .transformation import DEFAULT_PROJECT, export_any, transform
from .workflow import (
    ACCEPTED,
    REJECTED,
    Result,
    Workspace,
    WorkspaceLocked,
    describe_error,
    promote,
    reevaluate,
    resume,
    rollback,
    run_snapshot,
    status,
)

OPERATIONAL_EXIT = 3


def _emit(result: Result) -> int:
    for line in result.lines:
        print(line)
    return result.exit_code


def generate(
    scenario: str,
    out: Path,
    batch_id: str,
    *,
    seed: int = scenarios.SEED,
    customers: int = 1_000,
    orders: int = 10_000,
    repairs: str | None = None,
) -> Path:
    rows = scenarios.build(scenario, seed=seed, customers=customers, orders=orders)
    write_snapshot(
        out,
        rows,
        # The fixture generator writes the columns of contract v1.
        load_contract(DEFAULT_VERSION),
        batch_id,
        as_of=as_of_for(orders),
        generator={
            "name": "pipeline_reference.scenarios",
            "version": 1,
            "scenario": scenario,
            "seed": seed,
            "customers": customers,
            "orders": orders,
        },
        repairs_batch_id=repairs,
    )
    return out


def _published_summary(ws: Workspace) -> tuple[str | None, list[tuple]]:
    from . import ledger

    current = ledger.active(ws.db, load_contract(DEFAULT_VERSION).dataset_group)
    if current is None:
        return None, []
    rows = ws.db.execute(
        "SELECT currency, count(*) AS orders, sum(amount) AS amount "
        "FROM published.orders GROUP BY currency ORDER BY currency"
    ).fetchall()
    return current[0], rows


def _marts_summary(ws: Workspace) -> tuple[str | None, int, set[str]]:
    from . import ledger

    current = ledger.active_marts(ws.db, load_contract(DEFAULT_VERSION).dataset_group)
    if current is None:
        return None, 0, set()
    count = ws.db.execute("SELECT count(*) FROM marts.orders_enriched").fetchone()
    pubs = {
        row[0]
        for row in ws.db.execute(
            "SELECT DISTINCT publication_id FROM marts.orders_enriched"
        ).fetchall()
    }
    return current[1], int(count[0]) if count else 0, pubs


def demo(workspace: Path) -> int:
    """Healthy, rejected, repaired, unmapped country and seed fix; exit 0 when all match."""
    if (workspace / "reference.duckdb").exists():
        print(f"{workspace} already holds a ledger; the demo needs a fresh workspace")
        return OPERATIONAL_EXIT
    inputs = workspace / "demo-inputs"
    second_seed = scenarios.SEED + 1
    third_seed = scenarios.SEED + 2
    steps: list[tuple[str, str, int, str | None, str, str | None]] = [
        ("batch-001", "healthy", scenarios.SEED, None, ACCEPTED, ACCEPTED),
        ("batch-002", "null_customer_ids", second_seed, None, REJECTED, None),
        ("batch-003", "healthy", second_seed, "batch-002", ACCEPTED, ACCEPTED),
        ("batch-004", "unmapped_country", third_seed, None, ACCEPTED, REJECTED),
    ]
    seen_ok = True
    published_runs: list[str] = []
    marts_publications: list[str] = []
    with Workspace(workspace) as ws:
        for batch, scenario, seed, repairs, expected_ingest, expected_transform in steps:
            title = f"{batch}: {scenarios.SCENARIOS[scenario].description}"
            if repairs:
                title += f", repairing {repairs}"
            print(f"\n== {title}")
            snapshot = generate(scenario, inputs / batch, batch, seed=seed, repairs=repairs)
            result = run_snapshot(ws, snapshot)
            _emit(result)
            target, rows = _published_summary(ws)
            if result.outcome == ACCEPTED:
                if result.run_id is None:
                    raise RuntimeError(f"{batch}: accepted without a run")
                published_runs.append(result.run_id)
            expected_target = published_runs[-1] if published_runs else None
            print("published.orders by currency:")
            for currency, count, amount in rows:
                print(f"  {currency}  {count:>6} orders  {amount:>14}")
            if result.outcome != expected_ingest:
                print(f"!! expected {expected_ingest}, got {result.outcome}")
                seen_ok = False
            if target != expected_target:
                print(f"!! expected published run {expected_target}, got {target}")
                seen_ok = False
            if target is not None and sum(r[1] for r in rows) != 10_000:
                print("!! published.orders does not hold the accepted batch's 10000 orders")
                seen_ok = False

            if result.outcome == ACCEPTED and expected_transform is not None:
                trans = transform(ws)
                _emit(trans)
                if trans.outcome != expected_transform:
                    print(f"!! expected transform {expected_transform}, got {trans.outcome}")
                    seen_ok = False
                if trans.outcome == ACCEPTED:
                    if trans.event_id is None:
                        raise RuntimeError(f"{batch}: transform accepted without a publication")
                    marts_publications.append(trans.event_id)
                expected_marts_pub = marts_publications[-1] if marts_publications else None
                live_pub, mart_orders, mart_pubs = _marts_summary(ws)
                if live_pub != expected_marts_pub:
                    print(f"!! expected marts publication {expected_marts_pub}, got {live_pub}")
                    seen_ok = False
                if expected_marts_pub is not None and (
                    mart_orders != 10_000 or mart_pubs != {expected_marts_pub}
                ):
                    print(
                        f"!! marts.orders_enriched holds {mart_orders} rows for {sorted(mart_pubs)}"
                    )
                    seen_ok = False

        print("\n== repair dbt seed: map PT to iberia and transform active publication")
        repaired_project = workspace / "demo-transform"
        shutil.copytree(DEFAULT_PROJECT, repaired_project)
        seed_file = repaired_project / "seeds" / "country_regions.csv"
        seed_text = seed_file.read_text(encoding="utf-8")
        if not seed_text.endswith("\n"):
            seed_text += "\n"
        seed_file.write_text(seed_text + "PT,iberia\n", encoding="utf-8", newline="\n")
        repaired = transform(ws, project_dir=repaired_project)
        _emit(repaired)
        if repaired.outcome != ACCEPTED:
            print(f"!! expected repaired transform {ACCEPTED}, got {repaired.outcome}")
            seen_ok = False
        elif repaired.event_id is not None:
            marts_publications.append(repaired.event_id)
        expected_marts_pub = marts_publications[-1] if marts_publications else None
        live_pub, mart_orders, mart_pubs = _marts_summary(ws)
        if live_pub != expected_marts_pub:
            print(f"!! expected marts publication {expected_marts_pub}, got {live_pub}")
            seen_ok = False
        if expected_marts_pub is not None and (
            mart_orders != 10_000 or mart_pubs != {expected_marts_pub}
        ):
            print(f"!! marts.orders_enriched holds {mart_orders} rows for {sorted(mart_pubs)}")
            seen_ok = False

        print()
        _emit(status(ws))
    print("\ndemo: all expected outcomes observed" if seen_ok else "\ndemo: FAILED")
    return 0 if seen_ok else 1


def bootstrap_contract(version: int, fixture: Path | None) -> int:
    """Regenerate the stored dlt schema of one contract version.

    The generated fixture has contract v1's columns; any other version needs a
    known-good snapshot of its own, given as ``fixture``.
    """
    from .ingest import bootstrap_schema

    contract = load_contract(version)
    if fixture is not None:
        snapshot = read_manifest(fixture, contract)
        verify(snapshot)
        schema = bootstrap_schema(contract, snapshot)
    elif version != DEFAULT_VERSION:
        print(f"contract v{version} needs --fixture: the generator writes v1 columns")
        return OPERATIONAL_EXIT
    else:
        with tempfile.TemporaryDirectory() as tmp:
            snapshot = write_snapshot(
                Path(tmp),
                scenarios.build("healthy", customers=50, orders=200),
                contract,
                "bootstrap",
                as_of=as_of_for(200),
            )
            schema = bootstrap_schema(contract, snapshot)
    contract.schema_path.write_text(
        yaml.safe_dump(schema, sort_keys=False, allow_unicode=True),
        encoding="utf-8",
        newline="\n",
    )
    print(f"wrote {contract.schema_path}")
    return 0


class _Parser(argparse.ArgumentParser):
    """Usage errors exit 3: argparse's own 2 means inconclusive here."""

    def error(self, message: str):  # type: ignore[override]
        self.print_usage(sys.stderr)
        self.exit(OPERATIONAL_EXIT, f"{self.prog}: error: {message}\n")


def main(argv: Sequence[str] | None = None) -> int:
    parser = _Parser(prog="python -m pipeline_reference")
    sub = parser.add_subparsers(dest="command", required=True)

    def with_ws(p: argparse.ArgumentParser) -> argparse.ArgumentParser:
        p.add_argument("--workspace", type=Path, required=True)
        return p

    def with_cap(p: argparse.ArgumentParser) -> None:
        p.add_argument(
            "--profile-max-rows",
            type=int,
            default=None,
            help="profile at most this many rows; full_source checks then stay inconclusive",
        )

    with_ws(sub.add_parser("demo", help="healthy, rejected, repaired and dbt marts end to end"))
    p = with_ws(sub.add_parser("run", help="load, gate and maybe publish one snapshot"))
    p.add_argument("--snapshot", type=Path, required=True)
    with_cap(p)
    p.add_argument(
        "--transform",
        action="store_true",
        help="build and gate marts with dbt after an accepted publication",
    )
    p.add_argument(
        "--project-dir",
        type=Path,
        default=None,
        help="dbt project directory (with --transform; defaults to the bundled project)",
    )
    p = with_ws(
        sub.add_parser("transform", help="build, gate and swap marts from the active publication")
    )
    p.add_argument(
        "--project-dir",
        type=Path,
        default=None,
        help="dbt project directory (defaults to the bundled project)",
    )
    with_cap(p)
    p.add_argument(
        "--rebaseline",
        action="store_true",
        help="gate the marts without the active marts as baseline (needs --reason)",
    )
    p.add_argument("--reason", default=None, help="why the marts are rebaselined")
    with_ws(sub.add_parser("status", help="active publication, marts, runs and events"))
    p = with_ws(sub.add_parser("resume", help="continue an interrupted run"))
    p.add_argument("run_id")
    with_cap(p)
    p = with_ws(
        sub.add_parser("reevaluate", help="append a new evaluation of a ready run; never publishes")
    )
    p.add_argument("run_id")
    with_cap(p)
    p = with_ws(sub.add_parser("promote", help="gate a ready run again and publish it on purpose"))
    p.add_argument("run_id")
    p.add_argument("--reason", required=True)
    p.add_argument(
        "--rebaseline",
        action="store_true",
        help="gate without the baseline, as a first batch is (e.g. the first under a new contract)",
    )
    p = with_ws(sub.add_parser("rollback", help="republish an earlier accepted publication"))
    p.add_argument("publication_id")
    p.add_argument("--reason", required=True)
    p = with_ws(
        sub.add_parser(
            "export", help="rewrite the derived report files of a run or a transformation"
        )
    )
    p.add_argument("run_id", metavar="ID", help="a run ID or a transformation ID")
    p = sub.add_parser("generate", help="write a fixture snapshot")
    p.add_argument("--scenario", choices=sorted(scenarios.SCENARIOS), default="healthy")
    p.add_argument("--batch-id", required=True)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--seed", type=int, default=scenarios.SEED)
    p.add_argument("--customers", type=int, default=1_000)
    p.add_argument("--orders", type=int, default=10_000)
    p.add_argument("--repairs", default=None, help="batch ID this snapshot repairs")
    p = sub.add_parser("bootstrap-contract", help="maintainer: regenerate the stored dlt schema")
    p.add_argument("--version", type=int, default=DEFAULT_VERSION, dest="contract_version")
    p.add_argument("--fixture", type=Path, default=None, help="known-good snapshot to load")

    args = parser.parse_args(argv)
    if args.command == "transform":
        if args.rebaseline and not (args.reason or "").strip():
            parser.error("--rebaseline needs --reason")
        if args.profile_max_rows is not None and args.profile_max_rows < 1:
            parser.error("--profile-max-rows must be at least 1")
    try:
        if args.command == "generate":
            generate(
                args.scenario,
                args.out,
                args.batch_id,
                seed=args.seed,
                customers=args.customers,
                orders=args.orders,
                repairs=args.repairs,
            )
            print(f"wrote {args.out}")
            return 0
        if args.command == "bootstrap-contract":
            return bootstrap_contract(args.contract_version, args.fixture)
        if args.command == "demo":
            return demo(args.workspace)
        with Workspace(args.workspace) as ws:
            if args.command == "run":
                result = run_snapshot(ws, args.snapshot, max_rows=args.profile_max_rows)
                code = _emit(result)
                if args.transform and result.outcome == ACCEPTED:
                    return _emit(transform(ws, project_dir=args.project_dir))
                return code
            if args.command == "transform":
                return _emit(
                    transform(
                        ws,
                        project_dir=args.project_dir,
                        max_rows=args.profile_max_rows,
                        rebaseline=args.rebaseline,
                        reason=args.reason,
                    )
                )
            if args.command == "status":
                return _emit(status(ws))
            if args.command == "resume":
                return _emit(resume(ws, args.run_id, max_rows=args.profile_max_rows))
            if args.command == "reevaluate":
                return _emit(reevaluate(ws, args.run_id, max_rows=args.profile_max_rows))
            if args.command == "promote":
                return _emit(promote(ws, args.run_id, args.reason, rebaseline=args.rebaseline))
            if args.command == "rollback":
                return _emit(rollback(ws, args.publication_id, args.reason))
            if args.command == "export":
                return _emit(export_any(ws, args.run_id))
    except WorkspaceLocked as exc:
        print(f"error: {exc}", file=sys.stderr)
        return OPERATIONAL_EXIT
    except Exception as exc:
        # An unexpected failure is operational. Python's own exit status for an
        # uncaught exception is 1, which here means the data was rejected.
        print(f"operational error: {describe_error(exc)}", file=sys.stderr)
        return OPERATIONAL_EXIT
    parser.error(f"unknown command {args.command}")
    return OPERATIONAL_EXIT


if __name__ == "__main__":
    sys.exit(main())
