"""Single source of truth for table contracts (keys, columns, Parquet types).

`tests/test_infra.py` asserts that the Glue tables in `infra/template.yaml`
match these schemas, so the catalog and the files cannot drift apart.
"""
from __future__ import annotations

from dataclasses import dataclass

import pyarrow as pa

TS = pa.timestamp("ms")
TIMESTAMP_FORMAT = "%Y-%m-%d %H:%M:%S"

# Purchase years outside this range are quarantined. It mirrors the Athena
# partition projection range: a row outside it would be invisible to queries.
MIN_YEAR, MAX_YEAR = 2015, 2035


@dataclass(frozen=True)
class TableSpec:
    name: str
    natural_key: tuple[str, ...]
    schema: pa.Schema  # business columns kept in silver
    required: tuple[str, ...]  # must be non-null and parseable
    not_negative: tuple[str, ...] = ()
    positive: tuple[str, ...] = ()


LINEAGE = [pa.field("batch_id", pa.string()), pa.field("source_key", pa.string())]

TABLES: dict[str, TableSpec] = {
    "orders": TableSpec(
        "orders",
        ("order_id",),
        pa.schema(
            [
                ("order_id", pa.string()),
                ("customer_id", pa.string()),
                ("order_status", pa.string()),
                ("order_purchase_timestamp", TS),
                ("order_approved_at", TS),
                ("order_delivered_customer_date", TS),
                ("order_estimated_delivery_date", TS),
            ]
        ),
        required=("order_id", "order_purchase_timestamp"),
    ),
    "order_items": TableSpec(
        "order_items",
        ("order_id", "order_item_id"),
        pa.schema(
            [
                ("order_id", pa.string()),
                ("order_item_id", pa.int64()),
                ("product_id", pa.string()),
                ("seller_id", pa.string()),
                ("price", pa.float64()),
                ("freight_value", pa.float64()),
            ]
        ),
        required=("order_id", "order_item_id", "price", "freight_value"),
        not_negative=("price", "freight_value"),
    ),
    "order_payments": TableSpec(
        "order_payments",
        ("order_id", "payment_sequential"),
        pa.schema(
            [
                ("order_id", pa.string()),
                ("payment_sequential", pa.int64()),
                ("payment_type", pa.string()),
                ("payment_installments", pa.int64()),
                ("payment_value", pa.float64()),
            ]
        ),
        required=("order_id", "payment_sequential", "payment_value"),
        positive=("payment_value",),
    ),
    "customers": TableSpec(
        "customers",
        ("customer_id",),
        pa.schema(
            [
                ("customer_id", pa.string()),
                ("customer_unique_id", pa.string()),
                ("customer_city", pa.string()),
                ("customer_state", pa.string()),
            ]
        ),
        required=("customer_id",),
    ),
}

FACT_SCHEMA = pa.schema(
    [
        ("order_id", pa.string()),
        ("customer_id", pa.string()),
        ("customer_unique_id", pa.string()),
        ("customer_city", pa.string()),
        ("customer_state", pa.string()),
        ("order_status", pa.string()),
        ("order_purchase_timestamp", TS),
        ("order_approved_at", TS),
        ("order_delivered_customer_date", TS),
        ("order_estimated_delivery_date", TS),
        ("item_count", pa.int64()),
        ("payment_count", pa.int64()),
        ("expected_total", pa.float64()),
        ("paid_total", pa.float64()),
        ("amount_difference", pa.float64()),
        ("reconciliation_status", pa.string()),
        ("is_late_delivery", pa.bool_()),
        ("delivery_delay_days", pa.float64()),
    ]
)

AGG_SCHEMA = pa.schema(
    [
        ("customer_state", pa.string()),
        ("total_orders", pa.int64()),
        ("total_expected", pa.float64()),
        ("total_paid", pa.float64()),
        ("unique_customers", pa.int64()),
        ("mismatch_rate_pct", pa.float64()),
        ("late_delivery_rate_pct", pa.float64()),
    ]
)

QUARANTINE_SCHEMA = pa.schema(
    [
        ("source_key", pa.string()),
        ("source_row_number", pa.int64()),
        ("error_reason", pa.string()),
        ("raw_record", pa.string()),
    ]
)


def silver_schema(table: str) -> pa.Schema:
    schema = TABLES[table].schema
    for field in LINEAGE:
        schema = schema.append(field)
    return schema
