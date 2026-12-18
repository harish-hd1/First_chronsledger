"""AWS Lambda entry point: SQS batch of S3 events -> pipeline.

Failure routing
  * Poison (bad JSON, unknown file, unreadable CSV, missing columns): retrying cannot
    help, so the message goes straight to the DLQ with an `error_reason` attribute.
  * Anything else (throttling, lock timeout, bug): the message is reported as failed.
    SQS retries it and its redrive policy moves it to the DLQ after maxReceiveCount.
Either way the other messages in the batch are still processed.
"""
from __future__ import annotations

import json
import os
from urllib.parse import unquote_plus

from .lock import writer_lock
from .observability import log
from .pipeline import BronzeObject, apply, load
from .storage import S3Storage
from .validate import PoisonFile

LEASE_SECONDS = 330  # longer than the function timeout, shorter than queue visibility


def extract_objects(body: str) -> list[BronzeObject]:
    try:
        event = json.loads(body)
    except ValueError as exc:
        raise PoisonFile("message_not_json") from exc
    if isinstance(event, dict) and event.get("Event") == "s3:TestEvent":
        return []  # S3 sends this once when the notification is configured
    try:
        records = [r["s3"]["object"] for r in event["Records"]]
        objects = [BronzeObject(unquote_plus(o["key"]), o.get("versionId")) for o in records]
    except (KeyError, TypeError, AttributeError) as exc:
        raise PoisonFile("message_not_an_s3_event") from exc
    return [o for o in objects if not o.key.endswith("/")]  # console "create folder" markers


class Processor:
    def __init__(self, storage, sqs, dlq_url: str, lock_table: str):
        self.storage, self.sqs, self.dlq_url, self.lock_table = storage, sqs, dlq_url, lock_table

    def dead_letter(self, record: dict, reason: str) -> None:
        self.sqs.send_message(
            QueueUrl=self.dlq_url,
            MessageBody=record["body"],
            MessageAttributes={
                "error_reason": {"DataType": "String", "StringValue": reason[:250]},
                "original_message_id": {"DataType": "String", "StringValue": record["messageId"]},
            },
        )
        log(
            "dead_lettered",
            level="ERROR",
            metrics={"FilesDeadLettered": 1},
            error_reason=reason,
            message_id=record["messageId"],
        )

    def handle(self, event: dict, remaining_ms: int) -> dict:
        failed: set[str] = set()
        ready = []  # (message id, [(object, parsed file), ...])
        for record in event["Records"]:
            message_id = record["messageId"]
            try:
                try:
                    loaded = [(obj, load(self.storage, obj)) for obj in extract_objects(record["body"])]
                except PoisonFile as exc:
                    self.dead_letter(record, str(exc))
                    continue
                if loaded:
                    ready.append((message_id, loaded))
            except Exception as exc:  # noqa: BLE001 - isolate one message from the rest
                log("message_failed", level="ERROR", message_id=message_id, error=repr(exc))
                failed.add(message_id)

        if ready:
            wait = max(0, min(180, remaining_ms / 1000 - 90))
            try:
                with writer_lock(self.lock_table, lease_seconds=LEASE_SECONDS, wait_seconds=wait):
                    failed |= self._apply(ready)
            except Exception as exc:  # noqa: BLE001 - lock unavailable: retry all of them
                log("lock_failed", level="ERROR", error=repr(exc))
                failed |= {message_id for message_id, _ in ready}
        return {"batchItemFailures": [{"itemIdentifier": m} for m in sorted(failed)]}

    def _apply(self, ready) -> set[str]:
        """Apply everything at once; if that fails, one by one to isolate the culprit."""
        try:
            apply(self.storage, [pair for _, loaded in ready for pair in loaded])
            return set()
        except Exception as exc:  # noqa: BLE001
            log("apply_failed", level="ERROR", messages=len(ready), error=repr(exc))
            if len(ready) == 1:
                return {ready[0][0]}
        failed: set[str] = set()
        for message in ready:
            failed |= self._apply([message])
        return failed


_processor: Processor | None = None


def lambda_handler(event, context):
    global _processor
    if _processor is None:
        import boto3

        _processor = Processor(
            S3Storage(os.environ["LAKE_BUCKET"]),
            boto3.client("sqs"),
            os.environ["DLQ_URL"],
            os.environ["LOCK_TABLE"],
        )
    return _processor.handle(event, context.get_remaining_time_in_millis())
