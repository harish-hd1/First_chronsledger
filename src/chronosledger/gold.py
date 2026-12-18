"""Rebuild gold for the touched months only. Pure function of silver, so reruns are no-ops."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor

import numpy as np
import pandas as pd

from .schemas import AGG_SCHEMA, FACT_SCHEMA
from .silver import silver_table
from .storage import UNASSIGNED, PartitionedTable, Storage

MATCHED = "MATCHED"
UNPAID_PENDING = "UNPAID_PENDING"
ORPHAN_PAYMENT = "ORPHAN_PAYMENT"
AMOUNT_MISMATCH = "AMOUNT_MISMATCH"
TOLERANCE_CENTS = 1  # |expected_total - paid_total| <= 0.01


def fact_table(storage: Storage) -> PartitionedTable:
    return PartitionedTable(storage, "gold", "fact_order_reconciliation", FACT_SCHEMA)


def agg_table(storage: Storage) -> PartitionedTable:
    return PartitionedTable(storage, "gold", "agg_state_monthly_kpis", AGG_SCHEMA)


def _cents(amount: pd.Series) -> pd.Series:
    """Whole cents, so sums and the 0.01 tolerance are exact instead of floating point."""
    return (amount * 100).round().astype("int64")


def build_fact(
    orders: pd.DataFrame, items: pd.DataFrame, payments: pd.DataFrame, customers: pd.DataFrame
) -> pd.DataFrame:
    # Aggregate each side to one row per order BEFORE joining: no fan-out.
    item_totals = (
        items.assign(expected=_cents(items["price"]) + _cents(items["freight_value"]))
        .groupby("order_id")
        .agg(expected=("expected", "sum"), item_count=("order_item_id", "size"))
    )
    payment_totals = (
        payments.assign(paid=_cents(payments["payment_value"]))
        .groupby("order_id")
        .agg(paid=("paid", "sum"), payment_count=("payment_sequential", "size"))
    )

    known = orders.drop(columns=["_part", "batch_id", "source_key"], errors="ignore")
    known = known.assign(has_order=True)
    orphan_ids = payment_totals.index.difference(known["order_id"])
    orphans = pd.DataFrame({"order_id": orphan_ids, "has_order": False})
    base = known if orphans.empty else pd.concat([known, orphans], ignore_index=True)

    people = customers[["customer_id", "customer_unique_id", "customer_city", "customer_state"]]
    fact = (
        base.merge(item_totals, on="order_id", how="left")
        .merge(payment_totals, on="order_id", how="left")
        .merge(people, on="customer_id", how="left", validate="many_to_one")
    )
    for column in ("expected", "paid", "item_count", "payment_count"):
        fact[column] = fact[column].fillna(0).astype("int64")

    difference = fact["expected"] - fact["paid"]
    has_order = fact["has_order"].astype(bool)
    fact["reconciliation_status"] = np.select(
        [~has_order, fact["paid"] == 0, difference.abs() <= TOLERANCE_CENTS],
        [ORPHAN_PAYMENT, UNPAID_PENDING, MATCHED],
        default=AMOUNT_MISMATCH,
    )
    fact["expected_total"] = fact["expected"] / 100
    fact["paid_total"] = fact["paid"] / 100
    fact["amount_difference"] = difference / 100

    delivered = pd.to_datetime(fact["order_delivered_customer_date"])
    estimated = pd.to_datetime(fact["order_estimated_delivery_date"])
    comparable = delivered.notna() & estimated.notna()
    fact["is_late_delivery"] = (delivered > estimated).astype("boolean").where(comparable)
    fact["delivery_delay_days"] = ((delivered - estimated).dt.total_seconds() / 86400).round(4)
    return fact.sort_values("order_id", ignore_index=True)[FACT_SCHEMA.names]


def build_agg(fact: pd.DataFrame) -> pd.DataFrame:
    """KPIs per state for one month.

    Orphan payments are not orders, so they never count in total_orders or the rates.
    They do keep their paid amount (state UNKNOWN, partition 0/0) so that paid totals
    in both gold tables agree.
    """
    is_order = fact["reconciliation_status"] != ORPHAN_PAYMENT
    frame = pd.DataFrame(
        {
            "customer_state": fact["customer_state"].fillna("UNKNOWN"),
            "customer_unique_id": fact["customer_unique_id"],
            "orders": is_order.astype("int64"),
            "expected": _cents(fact["expected_total"]),
            "paid": _cents(fact["paid_total"]),
            "mismatched": (fact["reconciliation_status"] == AMOUNT_MISMATCH).astype("int64"),
            "delivered": fact["is_late_delivery"].notna().astype("int64"),
            "late": fact["is_late_delivery"].fillna(False).astype("int64"),
        }
    )
    agg = (
        frame.groupby("customer_state")
        .agg(
            total_orders=("orders", "sum"),
            expected=("expected", "sum"),
            paid=("paid", "sum"),
            unique_customers=("customer_unique_id", "nunique"),
            mismatched=("mismatched", "sum"),
            delivered=("delivered", "sum"),
            late=("late", "sum"),
        )
        .reset_index()
    )
    agg["total_expected"] = agg["expected"] / 100
    agg["total_paid"] = agg["paid"] / 100
    # A zero denominator gives NULL, not a misleading 0%.
    orders = agg["total_orders"].where(agg["total_orders"] > 0)
    delivered = agg["delivered"].where(agg["delivered"] > 0)
    agg["mismatch_rate_pct"] = (100 * agg["mismatched"] / orders).round(2)
    agg["late_delivery_rate_pct"] = (100 * agg["late"] / delivered).round(2)
    return agg[AGG_SCHEMA.names]


def rebuild_gold(storage: Storage, parts: set[int]) -> dict[str, int]:
    """Recompute both gold tables for `parts`; return status counts for those months."""
    parts = sorted(parts)
    silver = {
        name: dict(tuple(silver_table(storage, name).read(parts).groupby("_part")))
        for name in ("orders", "order_items", "order_payments", "customers")
    }
    empty = {name: silver_table(storage, name).read([]) for name in silver}

    def build(part: int) -> pd.Series:
        fact = build_fact(*(silver[n].get(part, empty[n]) for n in silver))
        fact_table(storage).overwrite(fact.assign(_part=part), [part])
        agg_table(storage).overwrite(build_agg(fact).assign(_part=part), [part])
        return fact["reconciliation_status"].value_counts()

    with ThreadPoolExecutor(4) as pool:
        counts = list(pool.map(build, parts))
    if not counts:
        return {}
    return {k: int(v) for k, v in pd.concat(counts).groupby(level=0).sum().items()}


__all__ = ["rebuild_gold", "build_fact", "build_agg", "fact_table", "agg_table", "UNASSIGNED"]
