"""Single-writer lease in DynamoDB.

Partitions are read, merged and overwritten, so two concurrent invocations could
lose each other's rows. The lease serialises them. It expires on its own if a
function dies while holding it.
"""
from __future__ import annotations

import time
import uuid
from contextlib import contextmanager


class LockTimeout(Exception):
    pass


@contextmanager
def writer_lock(table_name: str, *, lease_seconds: int, wait_seconds: float, client=None, poll: float = 2.0):
    import boto3

    ddb = client or boto3.client("dynamodb")
    owner = uuid.uuid4().hex
    key = {"lock_id": {"S": "lake-writer"}}
    deadline = time.monotonic() + wait_seconds
    while True:
        now = int(time.time())
        try:
            ddb.put_item(
                TableName=table_name,
                Item={**key, "owner": {"S": owner}, "expires_at": {"N": str(now + lease_seconds)}},
                ConditionExpression="attribute_not_exists(lock_id) OR expires_at < :now",
                ExpressionAttributeValues={":now": {"N": str(now)}},
            )
            break
        except ddb.exceptions.ConditionalCheckFailedException:
            if time.monotonic() >= deadline:
                raise LockTimeout(f"writer lock still held after {wait_seconds:.0f}s") from None
            time.sleep(poll)
    try:
        yield
    finally:
        try:
            ddb.delete_item(
                TableName=table_name,
                Key=key,
                ConditionExpression="#o = :me",
                ExpressionAttributeNames={"#o": "owner"},
                ExpressionAttributeValues={":me": {"S": owner}},
            )
        except ddb.exceptions.ConditionalCheckFailedException:
            pass  # the lease expired and someone else owns it now
