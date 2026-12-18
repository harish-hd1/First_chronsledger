"""Helpers shared by the command-line scripts."""
from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))

BATCH_FILES = ("orders", "order_items", "order_payments", "customers")
PROJECT = "chronosledger"


def sql(name: str) -> str:
    return next((ROOT / "sql").glob(f"{name}*.sql")).read_text(encoding="utf-8")


def heading(text: str) -> None:
    print(f"\n=== {text} " + "=" * max(0, 72 - len(text)))


def print_table(columns: list[str], rows: list[tuple]) -> None:
    cells = [[("NULL" if v is None else str(v)) for v in row] for row in rows]
    widths = [max([len(c), *(len(r[i]) for r in cells)]) for i, c in enumerate(columns)]
    print("  ".join(c.ljust(w) for c, w in zip(columns, widths)))
    print("  ".join("-" * w for w in widths))
    for row in cells:
        print("  ".join(v.ljust(w) for v, w in zip(row, widths)))


def require_batches(folder: Path) -> None:
    if not (folder / "batch_id=0002" / "customers.csv").exists():
        sys.exit(f"No batches in {folder}. Run: python scripts/make_batches.py")
