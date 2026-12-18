import contextlib
import io
from pathlib import Path

import pandas as pd
import pytest

from chronosledger.gold import agg_table, fact_table
from chronosledger.pipeline import BronzeObject, apply, load
from chronosledger.storage import LocalStorage
from make_batches import split
from make_sample_data import generate

HEADERS = {
    "orders": "order_id,customer_id,order_status,order_purchase_timestamp,order_approved_at,"
    "order_delivered_customer_date,order_estimated_delivery_date",
    "order_items": "order_id,order_item_id,product_id,seller_id,price,freight_value",
    "order_payments": "order_id,payment_sequential,payment_type,payment_installments,payment_value",
    "customers": "customer_id,customer_unique_id,customer_city,customer_state",
}


class Lake:
    def __init__(self, root: Path):
        self.storage = LocalStorage(root)

    def put(self, batch: str, table: str, *rows: str, data: bytes | None = None) -> BronzeObject:
        key = f"bronze/batch_id={batch}/{table}.csv"
        self.storage.write(key, data or "\n".join([HEADERS[table], *rows]).encode())
        return BronzeObject(key)

    def process(self, *objects: BronzeObject) -> None:
        with contextlib.redirect_stdout(io.StringIO()):
            apply(self.storage, [(o, load(self.storage, o)) for o in objects])

    def fact(self) -> pd.DataFrame:
        return fact_table(self.storage).read().sort_values("order_id").set_index("order_id")

    def agg(self) -> pd.DataFrame:
        return agg_table(self.storage).read()

    def contents(self, *layers: str) -> dict[str, bytes]:
        return {k: self.storage.read(k) for layer in layers for k in self.storage.list(f"{layer}/")}


@pytest.fixture
def lake(tmp_path):
    return Lake(tmp_path / "lake")


@pytest.fixture(scope="session")
def batches(tmp_path_factory):
    root = tmp_path_factory.mktemp("data")
    generate(root / "raw", orders=1500)
    split(root / "raw", root / "batches")
    return root
