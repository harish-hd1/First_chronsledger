"""Split the four Olist CSVs into two incremental batches.

Batch 1: all orders, items and customers, plus 90% of payments.
Batch 2: the 10% delayed payments, plus
  * replayed duplicates: 5% of every batch 1 table,
  * orphan payments:     1% of all payments, for order ids that do not exist,
  * invalid rows:        2% of each batch 2 file.
Invalid rows are corrupted COPIES, so no genuine record is ever lost.
`manifest.json` records what was injected, so quarantine counts can be checked.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd

SOURCES = {
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "order_payments": "olist_order_payments_dataset.csv",
    "customers": "olist_customers_dataset.csv",
}
DELAYED, REPLAYED, ORPHANS, INVALID = 0.10, 0.05, 0.01, 0.02

CORRUPTIONS = {
    "orders": [
        ("order_id", ""),
        ("order_purchase_timestamp", "2018-13-45 99:99:99"),
        ("order_delivered_customer_date", "not-a-date"),
    ],
    "order_items": [("order_id", ""), ("price", "-49.90"), ("freight_value", "-5.00")],
    "order_payments": [("order_id", ""), ("payment_value", "0.00"), ("payment_value", "-10.00")],
    "customers": [("customer_id", "")],
}


def corrupt(rows: pd.DataFrame, table: str) -> pd.DataFrame:
    rows = rows.copy().reset_index(drop=True)
    for i in range(len(rows)):
        column, value = CORRUPTIONS[table][i % len(CORRUPTIONS[table])]
        rows.loc[i, column] = value
    return rows


def split(source: Path, out: Path, seed: int = 42) -> dict:
    rng = np.random.default_rng(seed)
    missing = [f for f in SOURCES.values() if not (source / f).exists()]
    if missing:
        sys.exit(f"Missing in {source}: {', '.join(missing)}\nSee README, 'Get the data'.")
    data = {t: pd.read_csv(source / f, dtype=str, keep_default_na=False) for t, f in SOURCES.items()}

    payments = data["order_payments"]
    held_back = np.zeros(len(payments), dtype=bool)
    held_back[rng.choice(len(payments), round(len(payments) * DELAYED), replace=False)] = True
    batch1 = {**data, "order_payments": payments[~held_back]}

    batch2, manifest = {}, {"seed": seed, "batch_1": {t: len(d) for t, d in batch1.items()}, "batch_2": {}}
    for table, first in batch1.items():
        def sample(n: int, frame: pd.DataFrame = first) -> pd.DataFrame:
            return frame.iloc[rng.choice(len(frame), n, replace=False)]

        parts = {"replayed_duplicates": sample(round(len(first) * REPLAYED))}
        if table == "order_payments":
            parts["delayed"] = payments[held_back]
            orphans = sample(round(len(payments) * ORPHANS)).copy()
            orphans["order_id"] = [rng.bytes(16).hex() for _ in range(len(orphans))]
            orphans["payment_sequential"] = "1"
            orphans["payment_value"] = np.where(
                orphans["payment_value"].astype(float) > 0, orphans["payment_value"], "10.00"
            )
            parts["orphans"] = orphans
        clean = sum(len(p) for p in parts.values())
        parts["invalid"] = corrupt(sample(max(3, round(clean * INVALID / (1 - INVALID)))), table)
        merged = pd.concat(parts.values(), ignore_index=True)
        batch2[table] = merged.iloc[rng.permutation(len(merged))]
        manifest["batch_2"][table] = {"total": len(merged), **{k: len(v) for k, v in parts.items()}}

    for number, batch in (("0001", batch1), ("0002", batch2)):
        folder = out / f"batch_id={number}"
        folder.mkdir(parents=True, exist_ok=True)
        for table, frame in batch.items():
            frame.to_csv(folder / f"{table}.csv", index=False, lineterminator="\n")
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2))
    return manifest


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--source", type=Path, default=Path("data/raw"), help="folder with the Olist CSVs")
    ap.add_argument("--out", type=Path, default=Path("data/batches"))
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()
    print(json.dumps(split(args.source, args.out, args.seed), indent=2))
