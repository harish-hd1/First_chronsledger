"""Object storage behind one tiny interface, so the same pipeline runs on S3 and on disk."""
from __future__ import annotations

import io
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Protocol

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq


class ObjectNotFound(Exception):
    pass


class Storage(Protocol):
    def read(self, key: str, version: str | None = None) -> bytes: ...
    def write(self, key: str, data: bytes) -> None: ...
    def list(self, prefix: str) -> list[str]: ...
    def delete(self, key: str) -> None: ...


class LocalStorage:
    def __init__(self, root: str | Path):
        self.root = Path(root)

    def read(self, key: str, version: str | None = None) -> bytes:
        try:
            return (self.root / key).read_bytes()
        except FileNotFoundError as exc:
            raise ObjectNotFound(key) from exc

    def write(self, key: str, data: bytes) -> None:
        path = self.root / key
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(path.name + ".tmp")
        tmp.write_bytes(data)
        tmp.replace(path)  # atomic, like a single S3 PUT

    def list(self, prefix: str) -> list[str]:
        base = self.root / prefix
        if not base.exists():
            return []
        return sorted(
            p.relative_to(self.root).as_posix()
            for p in base.rglob("*")
            if p.is_file() and p.suffix != ".tmp"
        )

    def delete(self, key: str) -> None:
        (self.root / key).unlink(missing_ok=True)


class S3Storage:
    def __init__(self, bucket: str, client=None):
        import boto3
        from botocore.config import Config

        self.bucket = bucket
        self.s3 = client or boto3.client(
            "s3", config=Config(max_pool_connections=32, retries={"mode": "standard", "max_attempts": 5})
        )

    def read(self, key: str, version: str | None = None) -> bytes:
        from botocore.exceptions import ClientError

        kwargs = {"VersionId": version} if version else {}
        try:
            return self.s3.get_object(Bucket=self.bucket, Key=key, **kwargs)["Body"].read()
        except ClientError as exc:
            if exc.response["Error"]["Code"] in {"NoSuchKey", "NoSuchVersion", "404"}:
                raise ObjectNotFound(key) from exc
            raise

    def write(self, key: str, data: bytes) -> None:
        self.s3.put_object(Bucket=self.bucket, Key=key, Body=data)

    def list(self, prefix: str) -> list[str]:
        pages = self.s3.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=prefix)
        return sorted(o["Key"] for page in pages for o in page.get("Contents", []))

    def delete(self, key: str) -> None:
        self.s3.delete_object(Bucket=self.bucket, Key=key)


# --- partitioned Parquet -------------------------------------------------------
# A partition is one integer, year * 100 + month. 0 is the "unassigned" partition
# (purchase_year=0/purchase_month=0): rows whose order has not been seen.
UNASSIGNED = 0


def partition_key(layer: str, table: str, part: int) -> str:
    year, month = divmod(int(part), 100)
    return f"{layer}/{table}/purchase_year={year}/purchase_month={month}/part-0.parquet"


def _partition_of(key: str) -> int:
    year, month = (int(seg.split("=")[1]) for seg in key.split("/")[2:4])
    return year * 100 + month


def to_parquet(df: pd.DataFrame, schema: pa.Schema) -> bytes:
    table = pa.Table.from_pandas(df[schema.names], schema=schema, preserve_index=False, safe=False)
    buf = io.BytesIO()
    # Metadata such as the pandas index is dropped so equal data gives equal bytes.
    pq.write_table(table.replace_schema_metadata(None), buf, compression="snappy")
    return buf.getvalue()


class PartitionedTable:
    """One Parquet object per month. Overwriting it is a single atomic PUT."""

    def __init__(self, storage: Storage, layer: str, name: str, schema: pa.Schema):
        self.storage, self.layer, self.name, self.schema = storage, layer, name, schema

    def partitions(self) -> set[int]:
        return {_partition_of(k) for k in self.storage.list(f"{self.layer}/{self.name}/")}

    def read(self, parts: Iterable[int] | None = None, columns: list[str] | None = None) -> pd.DataFrame:
        """Return rows of the given partitions with the partition number in `_part`."""
        existing = self.partitions()
        wanted = sorted(existing if parts is None else existing & set(parts))

        def load(part: int) -> pd.DataFrame:
            raw = self.storage.read(partition_key(self.layer, self.name, part))
            frame = pq.ParquetFile(io.BytesIO(raw)).read(columns=columns).to_pandas()
            frame["_part"] = part
            return frame

        with ThreadPoolExecutor(8) as pool:
            frames = list(pool.map(load, wanted))
        if frames:
            return pd.concat(frames, ignore_index=True)
        names = columns or self.schema.names
        empty = self.schema.empty_table().select(names).to_pandas()
        empty["_part"] = pd.Series(dtype="int64")
        return empty

    def overwrite(self, df: pd.DataFrame, parts: Iterable[int]) -> None:
        """Replace exactly `parts` with the matching rows of `df`; empty partitions are removed."""
        groups = dict(tuple(df.groupby("_part"))) if len(df) else {}

        def save(part: int) -> None:
            key = partition_key(self.layer, self.name, part)
            if part in groups:
                self.storage.write(key, to_parquet(groups[part], self.schema))
            else:
                self.storage.delete(key)

        # UNASSIGNED goes last: if we crash midway, a re-homed row exists in both
        # places and the retry converges. The other order could lose it.
        real = [p for p in parts if p != UNASSIGNED]
        with ThreadPoolExecutor(8) as pool:
            list(pool.map(save, real))
        if UNASSIGNED in parts:
            save(UNASSIGNED)
