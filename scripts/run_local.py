"""Run the whole demo on this machine, with no cloud account.

The same pipeline code runs against a local folder. Uploading a file puts a
message on an in-memory queue; poison messages land in a local dead-letter list;
DuckDB plays the part of Athena.
"""
from __future__ import annotations

import argparse
import contextlib
import shutil
import sys
from pathlib import Path

import duckdb

# `common` puts src/ on the import path, so it has to come before `chronosledger`.
# isort: off
from common import BATCH_FILES, ROOT, heading, print_table, require_batches, sql
from chronosledger.pipeline import BronzeObject, apply, load
from chronosledger.storage import LocalStorage
from chronosledger.validate import PoisonFile
# isort: on


class LocalLake:
    def __init__(self, root: Path, log_path: Path):
        self.root, self.storage, self.log_path = root, LocalStorage(root), log_path
        self.queue: list[BronzeObject] = []
        self.dlq: list[tuple[str, str]] = []

    def upload(self, key: str, data: bytes) -> None:
        self.storage.write(key, data)
        self.queue.append(BronzeObject(key))  # "object created" event

    def upload_batch(self, batches: Path, number: str) -> None:
        for table in BATCH_FILES:
            name = f"batch_id={number}/{table}.csv"
            self.upload(f"bronze/{name}", (batches / name).read_bytes())

    def drain(self) -> None:
        with self.log_path.open("a", encoding="utf-8") as sink, contextlib.redirect_stdout(sink):
            ready = []
            for obj in self.queue:
                try:
                    ready.append((obj, load(self.storage, obj)))
                except PoisonFile as exc:
                    self.dlq.append((obj.key, str(exc)))
            self.queue.clear()
            if ready:
                apply(self.storage, ready)

    def query(self, statement: str) -> tuple[list[str], list[tuple]]:
        con = duckdb.connect()
        for layer in ("silver", "gold"):
            for folder in (self.root / layer).iterdir():
                con.execute(
                    f"CREATE VIEW {folder.name} AS SELECT * FROM read_parquet("
                    f"'{folder.as_posix()}/*/*/*.parquet', hive_partitioning=true)"
                )
        if any((self.root / "quarantine").rglob("*.parquet")):
            con.execute(
                f"CREATE VIEW quarantine AS SELECT * FROM read_parquet("
                f"'{(self.root / 'quarantine').as_posix()}/*/*/*.parquet', hive_partitioning=true, "
                f"hive_types={{'batch_id': VARCHAR}})"
            )
        result = con.execute(statement)
        return [d[0] for d in result.description], result.fetchall()

    def show(self, name: str) -> list[tuple]:
        columns, rows = self.query(sql(name))
        print_table(columns, rows)
        return rows


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--batches", type=Path, default=ROOT / "data/batches")
    ap.add_argument("--lake", type=Path, default=ROOT / "data/lake", help="rebuilt from scratch on every run")
    args = ap.parse_args()
    require_batches(args.batches)
    if args.lake.exists():
        if any(p.name not in {"bronze", "silver", "gold", "quarantine", "audit", "pipeline.log"}
               for p in args.lake.iterdir()):
            sys.exit(f"{args.lake} holds other files; refusing to clear it.")
        shutil.rmtree(args.lake)
    args.lake.mkdir(parents=True)
    lake = LocalLake(args.lake, args.lake / "pipeline.log")

    heading("1. Batch 1: 10% of payments have not arrived")
    lake.upload_batch(args.batches, "0001")
    lake.drain()
    lake.show("01")

    heading("2. Batch 2: delayed payments, duplicates, orphans, invalid rows")
    lake.upload_batch(args.batches, "0002")
    lake.drain()
    lake.show("01")

    heading("3. Quarantine")
    lake.show("03")

    heading("4. Idempotency: replay batch 2")
    before = lake.show("02")
    lake.upload_batch(args.batches, "0002")
    lake.drain()
    after = lake.show("02")
    print("PASS: totals identical" if before == after else "FAIL: totals changed")

    heading("5. Dead-letter queue: a malformed file next to a good one")
    lake.upload("bronze/batch_id=9999/orders.csv", b"\x00\xff\xfe not a csv \x9c")
    name = "batch_id=0002/customers.csv"
    lake.upload(f"bronze/{name}", (args.batches / name).read_bytes())
    lake.drain()
    print_table(["dead-lettered file", "error_reason"], lake.dlq)
    healthy = lake.query(sql("02"))[1] == after
    print("PASS: pipeline carried on, totals unchanged" if healthy else "FAIL: totals changed")

    heading("6. Partition pruning (size of the files each query has to open)")
    fact = args.lake / "gold/fact_order_reconciliation"
    full = sum(p.stat().st_size for p in fact.rglob("*.parquet"))
    month = sum(p.stat().st_size for p in (fact / "purchase_year=2017/purchase_month=11").glob("*.parquet"))
    print(f"all months: {full:,} bytes\n2017-11:    {month:,} bytes  ({100 * month / full:.1f}% of the full scan)")

    heading("7. Analytics")
    lake.show("05")
    print()
    lake.show("04")
    print(f"\nStructured logs: {lake.log_path}")
    if before != after or not healthy or len(lake.dlq) != 1:
        sys.exit(1)


if __name__ == "__main__":
    main()
