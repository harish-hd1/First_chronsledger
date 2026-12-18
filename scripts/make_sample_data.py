"""Generate synthetic CSVs with the Olist column layout, for tests and offline trials.

This is NOT the Olist dataset. Use the real Kaggle files for the actual demo.
"""
from __future__ import annotations

import argparse
from pathlib import Path

import numpy as np
import pandas as pd

STATES = ["SP", "RJ", "MG", "RS", "PR", "SC", "BA", "DF"]


def _ids(rng: np.random.Generator, n: int) -> np.ndarray:
    return np.array([rng.bytes(16).hex() for _ in range(n)], dtype=object)


def generate(out: Path, orders: int, seed: int = 7) -> None:
    rng = np.random.default_rng(seed)
    out.mkdir(parents=True, exist_ok=True)
    fmt = "%Y-%m-%d %H:%M:%S"

    order_id, customer_id = _ids(rng, orders), _ids(rng, orders)
    people = _ids(rng, int(orders * 0.96))
    unique_id = np.concatenate([people, rng.choice(people, orders - len(people))])
    start = pd.Timestamp("2016-09-04")
    bought = start + pd.to_timedelta(rng.integers(0, 770 * 86400, orders), unit="s")
    bought = pd.Series(bought)
    estimated = bought.dt.normalize() + pd.to_timedelta(rng.integers(12, 35, orders), unit="D")
    delivered = bought + pd.to_timedelta(rng.gamma(4, 3.2, orders) * 86400, unit="s")
    status = rng.choice(["delivered", "shipped", "canceled", "unavailable"], orders, p=[0.97, 0.012, 0.01, 0.008])
    is_delivered = pd.Series(status == "delivered")

    pd.DataFrame(
        {
            "order_id": order_id,
            "customer_id": customer_id,
            "order_status": status,
            "order_purchase_timestamp": bought.dt.strftime(fmt),
            "order_approved_at": (bought + pd.Timedelta(minutes=17)).dt.strftime(fmt),
            "order_delivered_carrier_date": (bought + pd.Timedelta(days=2)).dt.strftime(fmt),
            "order_delivered_customer_date": delivered.dt.strftime(fmt).where(is_delivered),
            "order_estimated_delivery_date": estimated.dt.strftime(fmt),
        }
    ).to_csv(out / "olist_orders_dataset.csv", index=False)

    n_items = rng.choice([1, 2, 3], orders, p=[0.88, 0.09, 0.03])
    n_items[status == "unavailable"] = 0  # Olist has paid orders without items
    item_order = np.repeat(order_id, n_items)
    item_no = np.concatenate([np.arange(1, n + 1) for n in n_items])
    price = rng.integers(500, 40000, len(item_order))
    freight = rng.integers(0, 4000, len(item_order))
    pd.DataFrame(
        {
            "order_id": item_order,
            "order_item_id": item_no,
            "product_id": _ids(rng, len(item_order)),
            "seller_id": _ids(rng, len(item_order)),
            "shipping_limit_date": "2018-01-01 00:00:00",
            "price": price / 100,
            "freight_value": freight / 100,
        }
    ).to_csv(out / "olist_order_items_dataset.csv", index=False)

    totals = pd.Series(price + freight).groupby(item_order).sum().reindex(order_id, fill_value=5000).to_numpy()
    totals = np.where(rng.random(orders) < 0.004, totals + 700, totals)  # genuine mismatches
    rows = []
    for oid, cents, split in zip(order_id, totals, rng.random(orders) < 0.04):
        first = int(cents * 0.6) if split else int(cents)
        rows.append((oid, 1, "credit_card" if split else rng.choice(["credit_card", "boleto", "debit_card"]), 3, first))
        if split:
            rows.append((oid, 2, "voucher", 1, int(cents) - first))
    payments = pd.DataFrame(
        rows, columns=["order_id", "payment_sequential", "payment_type", "payment_installments", "payment_value"]
    )
    payments["payment_value"] = payments["payment_value"] / 100
    payments.iloc[1:].to_csv(out / "olist_order_payments_dataset.csv", index=False)  # order 0 never pays

    pd.DataFrame(
        {
            "customer_id": customer_id,
            "customer_unique_id": unique_id,
            "customer_zip_code_prefix": "01001",
            "customer_city": "são paulo",
            "customer_state": rng.choice(STATES, orders),
        }
    ).to_csv(out / "olist_customers_dataset.csv", index=False)


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--out", type=Path, default=Path("data/sample"))
    ap.add_argument("--orders", type=int, default=5000)
    args = ap.parse_args()
    generate(args.out, args.orders)
    print(f"Synthetic sample ({args.orders} orders) written to {args.out}")
