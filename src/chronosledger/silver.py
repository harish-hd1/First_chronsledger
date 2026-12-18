"""Idempotent, order-independent upserts into month-partitioned silver tables."""
from __future__ import annotations

from dataclasses import dataclass, field

import pandas as pd

from .schemas import TABLES, silver_schema
from .storage import UNASSIGNED, PartitionedTable, Storage


def silver_table(storage: Storage, name: str) -> PartitionedTable:
    return PartitionedTable(storage, "silver", name, silver_schema(name))


def latest_per_key(existing: pd.DataFrame, incoming: pd.DataFrame, key: tuple[str, ...]) -> pd.DataFrame:
    """Keep one row per natural key: highest batch wins, then the most recently processed.

    Comparing batch ids (not arrival time) means replaying an old batch can never
    overwrite a newer version of a row.
    """
    frames = [f for f in (existing, incoming) if len(f)]
    if not frames:
        return existing
    both = pd.concat(frames, ignore_index=True)
    both = both.sort_values("batch_id", kind="stable")
    return both.drop_duplicates(list(key), keep="last").sort_values(list(key), ignore_index=True)


@dataclass
class UpsertResult:
    touched: set[int] = field(default_factory=set)
    vacated: set[int] = field(default_factory=set)  # partitions an order moved out of
    duplicates_dropped: int = 0


class PartitionIndex:
    """Maps order_id and customer_id to the purchase month of their order."""

    def __init__(self, storage: Storage):
        orders = silver_table(storage, "orders").read(columns=["order_id", "customer_id"])
        self.by_order = orders.set_index("order_id")["_part"]
        known = orders.dropna(subset=["customer_id"])
        self.by_customer = known.groupby("customer_id")["_part"].min()

    def assign(self, table: str, df: pd.DataFrame) -> pd.Series:
        lookup, column = (
            (self.by_customer, "customer_id") if table == "customers" else (self.by_order, "order_id")
        )
        return df[column].map(lookup).fillna(UNASSIGNED).astype("int64")


def upsert_orders(storage: Storage, incoming: pd.DataFrame) -> UpsertResult:
    table = silver_table(storage, "orders")
    index = PartitionIndex(storage).by_order
    ts = incoming["order_purchase_timestamp"]
    incoming = incoming.assign(_part=(ts.dt.year * 100 + ts.dt.month).astype("int64"))

    previous = set(index[index.index.isin(incoming["order_id"])].unique())
    parts = set(incoming["_part"].unique()) | previous
    existing = table.read(parts)
    merged = latest_per_key(existing, incoming, TABLES["orders"].natural_key)
    table.overwrite(merged, parts)

    moved = merged["order_id"].map(index).dropna()
    vacated = set(moved[moved != merged.loc[moved.index, "_part"]].astype(int))
    return UpsertResult(parts, vacated, len(existing) + len(incoming) - len(merged))


def upsert_child(
    storage: Storage, name: str, incoming: pd.DataFrame | None, index: PartitionIndex, recheck: set[int]
) -> UpsertResult:
    """Upsert items, payments or customers into the month of their order.

    `recheck` lists partitions whose rows may now belong elsewhere: the unassigned
    partition after new orders arrive, and months an order moved out of.
    """
    table = silver_table(storage, name)
    if incoming is None:
        incoming = table.read([])
    incoming = incoming.assign(_part=index.assign(name, incoming))

    parts = set(incoming["_part"].unique()) | (recheck & table.partitions())
    if not parts:
        return UpsertResult()
    existing = table.read(parts)
    existing["_part"] = index.assign(name, existing)
    destinations = set(existing["_part"].unique()) - parts
    if destinations:
        existing = pd.concat([table.read(destinations), existing], ignore_index=True)
        parts |= destinations

    merged = latest_per_key(existing, incoming, TABLES[name].natural_key)
    table.overwrite(merged, parts)
    return UpsertResult(parts, set(), len(existing) + len(incoming) - len(merged))
