import itertools
import json
import random
import subprocess
import sys

import duckdb
import pandas as pd
import pytest

from chronosledger.pipeline import BronzeObject
from common import ROOT

ORDER = "{id},c-{id},delivered,2017-11-05 10:00:00,2017-11-05 11:00:00,{delivered},2017-11-20 00:00:00"


def order(oid, delivered="2017-11-10 00:00:00"):
    return ORDER.format(id=oid, delivered=delivered)


def test_statuses_tolerance_and_no_fan_out(lake):
    lake.process(
        lake.put("0001", "orders", *(order(o) for o in ("match", "cent", "two", "unpaid", "empty", "paidnoitems"))),
        lake.put(
            "0001", "order_items",
            "match,1,p,s,10.10,0.20", "match,2,p,s,20.20,0.10", "cent,1,p,s,10.00,0",
            "two,1,p,s,10.00,0", "unpaid,1,p,s,5,1",
        ),
        lake.put(
            "0001", "order_payments",
            "match,1,voucher,1,10.00", "match,2,voucher,1,10.00", "match,3,credit_card,1,10.60",
            "cent,1,boleto,1,10.01", "two,1,boleto,1,10.02", "ghost,1,boleto,1,7.00", "paidnoitems,1,boleto,1,9",
        ),
        lake.put("0001", "customers", "c-match,u1,sao paulo,SP"),
    )
    fact = lake.fact()
    assert fact["reconciliation_status"].to_dict() == {
        "match": "MATCHED",
        "cent": "MATCHED",
        "two": "AMOUNT_MISMATCH",
        "unpaid": "UNPAID_PENDING",
        "empty": "UNPAID_PENDING",
        "paidnoitems": "AMOUNT_MISMATCH",
        "ghost": "ORPHAN_PAYMENT",
    }
    # 2 items x 3 payments: a naive join would give 6 rows and inflated totals.
    assert fact.loc["match", ["expected_total", "paid_total"]].tolist() == [30.6, 30.6]
    assert fact.loc["match", "customer_state"] == "SP"
    assert fact.loc["empty", ["expected_total", "paid_total"]].tolist() == [0, 0]


def test_delivery_sla(lake):
    lake.process(
        lake.put(
            "0001", "orders",
            order("early", "2017-11-18 00:00:00"), order("late", "2017-11-21 12:00:00"), order("open", ""),
        )
    )
    fact = lake.fact()
    assert bool(fact.loc["late", "is_late_delivery"]) and fact.loc["late", "delivery_delay_days"] == 1.5
    assert not fact.loc["early", "is_late_delivery"] and fact.loc["early", "delivery_delay_days"] == -2
    assert pd.isna(fact.loc["open", "is_late_delivery"]) and pd.isna(fact.loc["open", "delivery_delay_days"])
    assert lake.agg()["late_delivery_rate_pct"].item() == 50  # the open order is not in the denominator


def test_late_payment_updates_unpaid_order(lake):
    lake.process(lake.put("0001", "orders", order("a")), lake.put("0001", "order_items", "a,1,p,s,10,0"))
    assert lake.fact().loc["a", "reconciliation_status"] == "UNPAID_PENDING"
    lake.process(lake.put("0002", "order_payments", "a,1,boleto,1,10"))
    assert lake.fact()["reconciliation_status"].to_dict() == {"a": "MATCHED"}


def test_orphan_is_resolved_when_its_order_arrives(lake):
    lake.process(lake.put("0001", "order_payments", "a,1,boleto,1,10"))
    assert lake.fact().loc["a", "reconciliation_status"] == "ORPHAN_PAYMENT"
    lake.process(lake.put("0002", "orders", order("a")), lake.put("0002", "order_items", "a,1,p,s,10,0"))
    assert lake.fact()["reconciliation_status"].to_dict() == {"a": "MATCHED"}
    assert not [k for k in lake.contents("silver", "gold") if "purchase_year=0" in k]


def test_order_that_changes_month_does_not_leave_a_copy(lake):
    lake.process(
        lake.put("0001", "orders", order("a")),
        lake.put("0001", "order_items", "a,1,p,s,10,0"),
        lake.put("0001", "order_payments", "a,1,boleto,1,10"),
    )
    lake.process(lake.put("0002", "orders", order("a").replace("2017-11-05 10", "2017-12-05 10")))
    fact = lake.fact()
    assert fact["_part"].to_dict() == {"a": 201712} and fact.loc["a", "reconciliation_status"] == "MATCHED"


def test_old_batch_replay_never_overwrites_newer_version(lake):
    old = lake.put("0001", "orders", order("a").replace("delivered", "shipped"))
    new = lake.put("0002", "orders", order("a"))
    lake.process(old)
    lake.process(new)
    lake.process(old)
    assert lake.fact().loc["a", "order_status"] == "delivered"


def test_corrected_reupload_clears_quarantine(lake):
    lake.process(lake.put("0001", "order_payments", "a,1,boleto,1,-5"))
    assert len(lake.contents("quarantine")) == 1
    lake.process(lake.put("0001", "order_payments", "a,1,boleto,1,5"))
    assert not lake.contents("quarantine")


# --- full two-batch scenario -----------------------------------------------------
TABLES = ("orders", "order_items", "order_payments", "customers")


def upload(lake, batches, number):
    objects = []
    for table in TABLES:
        key = f"batch_id={number}/{table}.csv"
        lake.storage.write(f"bronze/{key}", (batches / "batches" / key).read_bytes())
        objects.append(BronzeObject(f"bronze/{key}"))
    return objects


@pytest.fixture
def loaded(lake, batches):
    lake.process(*upload(lake, batches, "0001"))
    lake.first = lake.fact()
    lake.process(*upload(lake, batches, "0002"))
    return lake


def test_state_transition_and_quarantine_counts(loaded, batches):
    manifest = json.loads((batches / "batches/manifest.json").read_text())["batch_2"]
    before, after = loaded.first["reconciliation_status"], loaded.fact()["reconciliation_status"]
    pending = before[before == "UNPAID_PENDING"].index
    assert len(pending) > 100
    assert set(after[pending]) <= {"MATCHED", "AMOUNT_MISMATCH", "UNPAID_PENDING"}
    assert (after == "UNPAID_PENDING").sum() == 1  # the one order that truly never paid
    assert (after == "ORPHAN_PAYMENT").sum() == manifest["order_payments"]["orphans"]
    for table in TABLES:
        audit = json.loads(loaded.storage.read(f"audit/batch_id=0002/{table}.json"))
        assert audit["rows_quarantined"] == manifest[table]["invalid"]
        assert audit["rows_read"] == manifest[table]["total"]


def test_replay_is_byte_identical(loaded, batches):
    before = loaded.contents("silver", "gold", "quarantine")
    loaded.process(*upload(loaded, batches, "0002"))
    loaded.process(*upload(loaded, batches, "0001"))
    assert loaded.contents("silver", "gold", "quarantine") == before


def test_result_does_not_depend_on_arrival_order(loaded, batches, tmp_path):
    from conftest import Lake

    expected = loaded.contents("gold")
    for seed in range(2):
        other = Lake(tmp_path / f"shuffled{seed}")
        objects = upload(other, batches, "0001") + upload(other, batches, "0002")
        random.Random(seed).shuffle(objects)
        for obj in objects:
            other.process(obj)
        assert other.contents("gold") == expected


def test_gold_matches_independent_sql_over_the_raw_source(loaded, batches):
    """Recompute from the original CSVs in DuckDB, bypassing all pipeline code."""
    raw = (batches / "raw").as_posix()
    expected = duckdb.sql(f"""
        WITH i AS (SELECT order_id, SUM(price::DECIMAL(12,2) + freight_value::DECIMAL(12,2)) e
                   FROM read_csv('{raw}/olist_order_items_dataset.csv', all_varchar=true) GROUP BY 1),
             p AS (SELECT order_id, SUM(payment_value::DECIMAL(12,2)) p
                   FROM read_csv('{raw}/olist_order_payments_dataset.csv', all_varchar=true) GROUP BY 1)
        SELECT order_id, COALESCE(e, 0)::DOUBLE e, COALESCE(p, 0)::DOUBLE p,
               CASE WHEN COALESCE(p, 0) = 0 THEN 'UNPAID_PENDING'
                    WHEN ABS(COALESCE(e, 0) - p) <= 0.01 THEN 'MATCHED' ELSE 'AMOUNT_MISMATCH' END s
        FROM read_csv('{raw}/olist_orders_dataset.csv', all_varchar=true)
        LEFT JOIN i USING (order_id) LEFT JOIN p USING (order_id) ORDER BY order_id""").fetchall()
    fact = loaded.fact()
    fact = fact[fact["reconciliation_status"] != "ORPHAN_PAYMENT"].reset_index()
    actual = list(
        fact[["order_id", "expected_total", "paid_total", "reconciliation_status"]].itertuples(index=False, name=None)
    )
    assert actual == expected


def test_agg_agrees_with_fact(loaded):
    fact, agg = loaded.fact(), loaded.agg()
    orders = fact[fact["reconciliation_status"] != "ORPHAN_PAYMENT"]
    assert agg["total_orders"].sum() == len(orders)
    assert agg["total_paid"].sum() == pytest.approx(fact["paid_total"].sum(), abs=0.005)
    assert agg["total_expected"].sum() == pytest.approx(fact["expected_total"].sum(), abs=0.005)
    for part, state in itertools.islice(zip(agg["_part"], agg["customer_state"]), 20):
        row = agg[(agg["_part"] == part) & (agg["customer_state"] == state)].iloc[0]
        group = orders[(orders["_part"] == part) & (orders["customer_state"] == state)]
        assert row["unique_customers"] == group["customer_unique_id"].nunique()


def test_offline_demo_script_runs_from_the_command_line(batches, tmp_path):
    command = [sys.executable, str(ROOT / "scripts/run_local.py")]
    command += ["--batches", str(batches / "batches"), "--lake", str(tmp_path / "lake")]
    done = subprocess.run(command, capture_output=True, text=True, check=False)
    assert done.returncode == 0, done.stderr
    assert done.stdout.count("PASS") == 2 and "FAIL" not in done.stdout
