"""bronze object(s) -> quarantine + silver -> gold, shared by the Lambda and the local runner."""
from __future__ import annotations

import json
import time
from dataclasses import dataclass

import pandas as pd

from .gold import rebuild_gold
from .observability import log
from .schemas import QUARANTINE_SCHEMA
from .silver import PartitionIndex, upsert_child, upsert_orders
from .storage import UNASSIGNED, ObjectNotFound, Storage, to_parquet
from .validate import ParsedFile, PoisonFile, parse_file, parse_key

CHILD_TABLES = ("order_items", "order_payments", "customers")


@dataclass(frozen=True)
class BronzeObject:
    key: str
    version: str | None = None


def load(storage: Storage, obj: BronzeObject) -> ParsedFile:
    """Read and validate one bronze object. Raises PoisonFile if it can never succeed."""
    parse_key(obj.key)  # reject unknown names before downloading them
    try:
        data = storage.read(obj.key, obj.version)
    except ObjectNotFound as exc:
        raise PoisonFile("object_not_found") from exc
    return parse_file(obj.key, data)


def apply(storage: Storage, files: list[tuple[BronzeObject, ParsedFile]]) -> None:
    """Apply validated files to quarantine, silver and gold, then write audit records.

    Every write is an overwrite of a deterministic key, so running this again with
    the same files (a retry or a re-upload) leaves the lake unchanged.
    """
    started = time.monotonic()
    for _, parsed in files:
        _write_quarantine(storage, parsed)

    incoming: dict[str, pd.DataFrame] = {}
    for _, parsed in files:
        if len(parsed.valid):
            frames = [incoming[parsed.table]] if parsed.table in incoming else []
            incoming[parsed.table] = pd.concat([*frames, parsed.valid], ignore_index=True)

    touched: set[int] = set()
    recheck: set[int] = set()
    duplicates: dict[str, int] = {}
    if "orders" in incoming:
        result = upsert_orders(storage, incoming["orders"])
        touched |= result.touched
        recheck = {UNASSIGNED} | result.vacated
        duplicates["orders"] = result.duplicates_dropped

    if incoming:
        index = PartitionIndex(storage)
        for table in CHILD_TABLES:
            result = upsert_child(storage, table, incoming.get(table), index, recheck)
            touched |= result.touched
            duplicates[table] = result.duplicates_dropped

    statuses = rebuild_gold(storage, touched)
    duration_ms = round((time.monotonic() - started) * 1000)

    for obj, parsed in files:
        audit = {
            "source_key": obj.key,
            "version_id": obj.version,
            "batch_id": parsed.batch_id,
            "table": parsed.table,
            "rows_read": parsed.rows_read,
            "rows_ingested": len(parsed.valid),
            "rows_quarantined": len(parsed.quarantined),
            "quarantine_reasons": _reason_counts(parsed),
        }
        storage.write(
            f"audit/batch_id={parsed.batch_id}/{parsed.table}.json", json.dumps(audit, indent=2).encode()
        )
        log(
            "file_processed",
            metrics={"RowsIngested": len(parsed.valid), "RowsQuarantined": len(parsed.quarantined)},
            dimensions={"Table": parsed.table},
            **audit,
        )
    log(
        "batch_processed",
        metrics={"BatchDurationMs": duration_ms, "FilesProcessed": len(files)},
        partitions_rebuilt=sorted(int(p) for p in touched),
        duplicates_dropped=duplicates,
        status_counts_in_rebuilt_partitions=statuses,
    )


def _write_quarantine(storage: Storage, parsed: ParsedFile) -> None:
    key = f"quarantine/table_name={parsed.table}/batch_id={parsed.batch_id}/part-0.parquet"
    if len(parsed.quarantined):
        storage.write(key, to_parquet(parsed.quarantined, QUARANTINE_SCHEMA))
    else:
        storage.delete(key)  # a corrected re-upload clears its earlier rejects


def _reason_counts(parsed: ParsedFile) -> dict[str, int]:
    reasons = parsed.quarantined["error_reason"].str.split(": ").str[0]
    return {k: int(v) for k, v in reasons.value_counts().items()}
