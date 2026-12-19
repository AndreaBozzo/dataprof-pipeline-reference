"""Named scenarios: a healthy fixture plus one deliberate defect each.

Each scenario changes the healthy rows in one way and states the workflow
outcome it must produce. The defects are planted at known counts so tests can
compare observed numbers with the truth.
"""

from __future__ import annotations

import copy
import random
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta

from .source import Rows, generate_rows

SEED = 20261010


@dataclass(frozen=True)
class Scenario:
    name: str
    description: str
    expected: str  # workflow outcome: accepted, rejected or inconclusive
    mutate: Callable[[Rows, random.Random], None]
    profile_max_rows: int | None = None


def _healthy(rows: Rows, rnd: random.Random) -> None:
    pass


def _null_customer_ids(rows: Rows, rnd: random.Random) -> None:
    """8% of orders lose their customer_id: four times the 2% ceiling."""
    orders = rows["orders"]
    already = sum(1 for r in orders if r["customer_id"] is None)
    target = round(len(orders) * 0.08)
    candidates = [r for r in orders if r["customer_id"] is not None]
    for row in rnd.sample(candidates, target - already):
        row["customer_id"] = None


def _rising_guest_orders(rows: Rows, rnd: random.Random) -> None:
    """1.9% of orders lose their customer_id: under the 2% ceiling, but up from 0.5%.

    Only the rule about change from the accepted batch can catch it."""
    orders = rows["orders"]
    already = sum(1 for r in orders if r["customer_id"] is None)
    target = round(len(orders) * 0.019)
    candidates = [r for r in orders if r["customer_id"] is not None]
    for row in rnd.sample(candidates, target - already):
        row["customer_id"] = None


def _duplicate_order_ids(rows: Rows, rnd: random.Random) -> None:
    """Ten orders reuse another order's ID; dlt's _dlt_id keeps the rows distinct."""
    orders = rows["orders"]
    for row in rnd.sample(orders[10:], 10):
        row["order_id"] = orders[rnd.randrange(10)]["order_id"]


def _orphan_customer_ids(rows: Rows, rnd: random.Random) -> None:
    """Five orders name customers that do not exist."""
    for index, row in enumerate(rnd.sample(rows["orders"], 5)):
        row["customer_id"] = f"C9{index:04d}X"


def _negative_amount(rows: Rows, rnd: random.Random) -> None:
    rnd.choice(rows["orders"])["amount"] = "-1.00"


def _unknown_currency(rows: Rows, rnd: random.Random) -> None:
    rnd.choice(rows["orders"])["currency"] = "XXX"


def _numeric_country_codes(rows: Rows, rnd: random.Random) -> None:
    """The feed switched to ISO 3166 numeric codes: text to dlt, integers to dataprof.

    The column is still non-null text of the declared dlt type, so only the
    declared dataprof type can catch it."""
    numeric = {"DE": "276", "ES": "724", "FR": "250", "IT": "380", "NL": "528"}
    for row in rows["customers"]:
        row["country_code"] = numeric[row["country_code"]]


def _amount_in_cents(rows: Rows, rnd: random.Random) -> None:
    """Every amount arrives in cents: 100 times the value, still a valid decimal."""
    for row in rows["orders"]:
        units, cents = row["amount"].split(".")
        row["amount"] = f"{int(units + cents)}.00"


def _extra_column(rows: Rows, rnd: random.Random) -> None:
    for row in rows["orders"][:3]:
        row["discount"] = "1.00"


def _bad_amount(rows: Rows, rnd: random.Random) -> None:
    rnd.choice(rows["orders"])["amount"] = "twelve"


def _missing_amount(rows: Rows, rnd: random.Random) -> None:
    del rnd.choice(rows["orders"])["amount"]


def _empty_orders(rows: Rows, rnd: random.Random) -> None:
    rows["orders"].clear()


def _stale_orders(rows: Rows, rnd: random.Random) -> None:
    """The source stopped: every order is 30 days older than the extract.

    Keys, nulls, volume and domains all stay healthy, so only the freshness
    ceiling can catch it."""
    for row in rows["orders"]:
        ordered = datetime.strptime(row["ordered_at"], "%Y-%m-%dT%H:%M:%SZ")
        row["ordered_at"] = (ordered - timedelta(days=30)).strftime("%Y-%m-%dT%H:%M:%SZ")


def _truncated_snapshot(rows: Rows, rnd: random.Random) -> None:
    """An extract that stopped early: 5% of the customers and their orders.

    The slice is internally consistent (no orphans, no guest orders to skew
    the null rate), so the volume floor is the only rule that can catch it.
    """
    customers = rows["customers"][: len(rows["customers"]) // 20]
    kept = {row["customer_id"] for row in customers}
    rows["customers"] = customers
    rows["orders"] = [o for o in rows["orders"] if o["customer_id"] in kept]


def _unmapped_country(rows: Rows, rnd: random.Random) -> None:
    """10% of customers arrive with PT, a valid code not yet in the region seed.

    Ingestion accepts the batch: country_code is valid non-null text and keys
    hold. Downstream, orders_enriched left joins country_regions and produces
    NULL regions, which dataprof's mart gate catches.
    """
    customers = rows["customers"]
    target = round(len(customers) * 0.10)
    for row in rnd.sample(customers, target):
        row["country_code"] = "PT"


SCENARIOS = {
    s.name: s
    for s in (
        Scenario("healthy", "valid snapshot", "accepted", _healthy),
        Scenario(
            "null_customer_ids", "8% of orders without customer_id", "rejected", _null_customer_ids
        ),
        Scenario(
            "rising_guest_orders",
            "1.9% of orders without customer_id, up from 0.5%",
            "rejected",
            _rising_guest_orders,
        ),
        Scenario("duplicate_order_ids", "ten reused order IDs", "rejected", _duplicate_order_ids),
        Scenario(
            "orphan_customer_ids",
            "five orders naming unknown customers",
            "rejected",
            _orphan_customer_ids,
        ),
        Scenario("negative_amount", "one negative amount", "rejected", _negative_amount),
        Scenario("unknown_currency", "one currency outside the set", "rejected", _unknown_currency),
        Scenario(
            "numeric_country_codes",
            "country codes arrive as ISO numeric codes",
            "rejected",
            _numeric_country_codes,
        ),
        Scenario(
            "amount_in_cents", "every amount 100 times its value", "rejected", _amount_in_cents
        ),
        Scenario("extra_column", "orders gain a discount field", "rejected", _extra_column),
        Scenario("bad_amount", "one amount that is not a number", "rejected", _bad_amount),
        Scenario("missing_amount", "one order without amount", "rejected", _missing_amount),
        Scenario("empty_orders", "no orders at all", "rejected", _empty_orders),
        Scenario(
            "stale_orders", "every order 30 days older than the extract", "rejected", _stale_orders
        ),
        Scenario(
            "truncated_snapshot",
            "5% of each table, below the volume floor",
            "rejected",
            _truncated_snapshot,
        ),
        Scenario(
            "unmapped_country",
            "10% of customers have country_code PT, unmapped in the region seed",
            "accepted",
            _unmapped_country,
        ),
        Scenario(
            "capped_profile",
            "valid snapshot profiled with a deliberate row cap",
            "inconclusive",
            _healthy,
            profile_max_rows=500,
        ),
    )
}


def build(name: str, *, seed: int = SEED, customers: int = 1_000, orders: int = 10_000) -> Rows:
    scenario = SCENARIOS[name]
    rows = copy.deepcopy(generate_rows(seed, customers, orders))
    scenario.mutate(rows, random.Random(f"{seed}:{name}"))
    return rows
