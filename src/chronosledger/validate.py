"""Bronze CSV -> typed valid rows + quarantined rows. A bad row never fails the file."""
from __future__ import annotations

import csv
import io
import json
import re
from dataclasses import dataclass

import numpy as np
import pandas as pd
import pyarrow as pa

from .schemas import MAX_YEAR, MIN_YEAR, TABLES, TIMESTAMP_FORMAT, TableSpec

BRONZE_KEY = re.compile(
    r"^bronze/batch_id=(?P<batch>\d{4})/(?P<table>orders|order_items|order_payments|customers)\.csv$"
)


class PoisonFile(Exception):
    """The file as a whole can never be processed. Retrying is pointless: send it to the DLQ."""


@dataclass
class ParsedFile:
    key: str
    table: str
    batch_id: str
    rows_read: int
    valid: pd.DataFrame
    quarantined: pd.DataFrame


def parse_key(key: str) -> tuple[str, str]:
    match = BRONZE_KEY.match(key)
    if not match:
        raise PoisonFile("unexpected_key: want bronze/batch_id=NNNN/<table>.csv")
    return match["table"], match["batch"]


def parse_file(key: str, data: bytes) -> ParsedFile:
    table, batch_id = parse_key(key)
    spec = TABLES[table]
    good, broken = _read_csv(spec, data)
    valid, invalid = _validate(spec, good)

    valid["batch_id"] = batch_id
    valid["source_key"] = key
    quarantined = pd.concat([broken, invalid], ignore_index=True).sort_values("source_row_number")
    quarantined.insert(0, "source_key", key)
    return ParsedFile(key, table, batch_id, len(good) + len(broken), valid, quarantined)


def _read_csv(spec: TableSpec, data: bytes) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Return (string frame indexed by source line, rows with the wrong number of fields)."""
    if not data.strip():
        raise PoisonFile("empty_file")
    try:
        rows = list(csv.reader(io.StringIO(data.decode("utf-8-sig"), newline=""), strict=True))
    except UnicodeDecodeError as exc:
        raise PoisonFile(f"not_utf8: {exc.reason}") from exc
    except csv.Error as exc:
        raise PoisonFile(f"malformed_csv: {exc}") from exc

    header = [h.strip() for h in rows[0]]
    missing = [c for c in spec.schema.names if c not in header]
    if missing:
        raise PoisonFile(f"missing_columns: {','.join(missing)}")

    good, numbers, broken = [], [], []
    for number, row in enumerate(rows[1:], start=2):  # line 1 is the header
        if not row:
            continue
        if len(row) == len(header):
            good.append(row)
            numbers.append(number)
        else:
            broken.append((number, f"malformed_row: {len(row)} fields, expected {len(header)}", json.dumps(row)))

    frame = pd.DataFrame(good, columns=header, index=pd.Index(numbers, dtype="int64"), dtype=object)
    frame = frame.apply(lambda col: col.str.strip()) if len(frame) else frame
    frame = frame.astype(object).where(frame.notna() & (frame != ""), None)
    return frame, pd.DataFrame(broken, columns=["source_row_number", "error_reason", "raw_record"])


def _validate(spec: TableSpec, raw: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    typed = pd.DataFrame(index=raw.index)
    problems: list[tuple[pd.Series, str]] = []

    for field in spec.schema:
        name, source = field.name, raw[field.name]
        present = source.notna()
        if pa.types.is_timestamp(field.type):
            values = pd.to_datetime(source, format=TIMESTAMP_FORMAT, errors="coerce").astype("datetime64[ms]")
            problems.append((present & values.isna(), f"invalid_timestamp:{name}"))
        elif pa.types.is_floating(field.type) or pa.types.is_integer(field.type):
            values = pd.to_numeric(source, errors="coerce").astype("float64")
            values = values.where(np.isfinite(values))
            if pa.types.is_integer(field.type):
                values = values.where(values % 1 == 0)
            problems.append((present & values.isna(), f"invalid_number:{name}"))
            if pa.types.is_integer(field.type):
                values = values.astype("Int64")
        else:
            values = source
        typed[name] = values

    for name in spec.required:
        problems.append((raw[name].isna(), f"missing:{name}"))
    for name in spec.not_negative:
        problems.append((typed[name] < 0, f"negative:{name}"))
    for name in spec.positive:
        problems.append((typed[name] <= 0, f"not_positive:{name}"))
    if spec.name == "orders":
        year = typed["order_purchase_timestamp"].dt.year
        problems.append(((year < MIN_YEAR) | (year > MAX_YEAR), "out_of_range:order_purchase_timestamp"))

    reasons = pd.Series("", index=raw.index, dtype=object)
    for mask, reason in problems:
        mask = mask.fillna(False).astype(bool)
        reasons[mask] = reasons[mask].map(lambda r, reason=reason: f"{r};{reason}" if r else reason)

    bad = reasons != ""
    invalid = pd.DataFrame(
        {
            "source_row_number": raw.index[bad],
            "error_reason": reasons[bad].to_numpy(),
            "raw_record": [json.dumps(r, ensure_ascii=False) for r in raw[bad].to_dict("records")],
        }
    )
    return typed[~bad].copy(), invalid
