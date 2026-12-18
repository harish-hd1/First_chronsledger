"""Drive the live demo against the deployed stack.

  batch1    upload batch 1, wait, show status counts
  batch2    upload batch 2, wait, show the state transition and quarantine
  replay    re-upload batch 2 and prove that gold does not change
  poison    send a malformed file and a malformed message, show them in the DLQ
  pruning   same query for all months and for one month, with bytes scanned
  analytics state KPIs and the payment-method breakdown
  status    show status counts
  all       every step in order
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

from botocore.exceptions import ClientError

from aws_common import add_aws_args, run_athena, session, stack_outputs
from common import BATCH_FILES, ROOT, heading, print_table, require_batches, sql


class Demo:
    def __init__(self, s, outputs: dict, batches: Path, timeout: int = 900, poll: float = 3):
        self.s, self.out, self.batches = s, outputs, batches
        self.timeout, self.poll = timeout, poll
        self.s3, self.sqs = s.client("s3"), s.client("sqs")
        self.bucket = outputs["LakeBucketName"]

    def show(self, name: str) -> list[tuple]:
        columns, rows, _ = run_athena(self.s, self.out, sql(name))
        print_table(columns, rows)
        return rows

    def upload_and_wait(self, number: str) -> None:
        versions = {}
        for table in BATCH_FILES:
            key = f"batch_id={number}/{table}.csv"
            print(f"uploading s3://{self.bucket}/bronze/{key}")
            body = (self.batches / key).read_bytes()
            put = self.s3.put_object(Bucket=self.bucket, Key=f"bronze/{key}", Body=body)
            versions[table] = put["VersionId"]
        print("waiting for S3 -> SQS -> Lambda ", end="", flush=True)
        audits = self._wait(lambda: self._audits(number, versions), "processing")
        print(" done")
        print_table(
            ["file", "rows_read", "ingested", "quarantined"],
            [(a["table"], a["rows_read"], a["rows_ingested"], a["rows_quarantined"]) for a in audits],
        )

    def _audits(self, number: str, versions: dict[str, str]):
        """Audit records are written last and name the exact object version they cover."""
        audits = []
        for table, version in versions.items():
            try:
                raw = self.s3.get_object(Bucket=self.bucket, Key=f"audit/batch_id={number}/{table}.json")
            except ClientError as exc:
                if exc.response["Error"]["Code"] != "NoSuchKey":
                    raise
                return None
            audit = json.loads(raw["Body"].read())
            if audit["version_id"] != version:
                return None
            audits.append(audit)
        return audits

    def _wait(self, check, what: str):
        deadline = time.monotonic() + self.timeout
        while time.monotonic() < deadline:
            result = check()
            if result:
                return result
            print(".", end="", flush=True)
            time.sleep(self.poll)
        sys.exit(f"\nTimed out waiting for {what}. Check the log group {self.out['ProcessorLogGroupName']}.")

    # --- steps ---------------------------------------------------------------
    def status(self) -> None:
        self.show("01")

    def batch1(self) -> None:
        heading("Batch 1: 10% of payments have not arrived")
        self.upload_and_wait("0001")
        print()
        self.show("01")

    def batch2(self) -> None:
        heading("Before batch 2")
        self.show("01")
        heading("Batch 2: delayed payments, duplicates, orphans, invalid rows")
        self.upload_and_wait("0002")
        print()
        self.show("01")
        heading("Quarantine")
        self.show("03")

    def replay(self) -> None:
        heading("Idempotency: replay batch 2")
        before = self.show("02")
        self.upload_and_wait("0002")
        after = self.show("02")
        if before != after:
            sys.exit("FAIL: totals changed")
        print("PASS: totals identical")

    def poison(self) -> None:
        heading("Dead-letter queue")
        before = self.show("02")
        marker = f"not an S3 event {time.time():.0f}"
        key = "bronze/batch_id=9999/orders.csv"
        version = self.s3.put_object(Bucket=self.bucket, Key=key, Body=b"\x00\xff\xfe not a csv")["VersionId"]
        self.sqs.send_message(QueueUrl=self.out["IngestQueueUrl"], MessageBody=marker)
        print(f"sent a malformed file ({key}) and a malformed message ", end="", flush=True)
        seen: dict[str, tuple] = {}

        def arrived():
            messages = self.sqs.receive_message(
                QueueUrl=self.out["DeadLetterQueueUrl"],
                MaxNumberOfMessages=10,
                VisibilityTimeout=1,  # only peeking: messages stay in the DLQ
                WaitTimeSeconds=1,
                MessageAttributeNames=["All"],
            ).get("Messages", [])
            for message in messages:
                reason = message.get("MessageAttributes", {}).get("error_reason", {}).get("StringValue", "max retries")
                if version in message["Body"]:
                    seen["file"] = (key, reason)
                elif message["Body"] == marker:
                    seen["message"] = ("raw SQS message", reason)
            return len(seen) == 2

        self._wait(arrived, "the DLQ")
        print(" done")
        print_table(["dead-lettered", "error_reason"], list(seen.values()))
        if before != self.show("02"):
            sys.exit("FAIL: totals changed")
        print("PASS: both in the DLQ, gold untouched")

    def pruning(self) -> None:
        heading("Partition pruning")
        _, _, full = run_athena(self.s, self.out, sql("06"))
        _, _, pruned = run_athena(self.s, self.out, sql("07"))
        share = f"{100 * pruned / full:.1f}%" if full else "n/a"
        print_table(["query", "bytes scanned"], [("all months", f"{full:,}"), ("2017-11 only", f"{pruned:,}")])
        print(f"The single-month query scans {share} of the full scan.")

    def analytics(self) -> None:
        heading("State KPIs, 2017-11")
        self.show("05")
        heading("Payment methods")
        self.show("04")

    def all(self) -> None:
        for step in (self.batch1, self.batch2, self.replay, self.poison, self.pruning, self.analytics):
            step()


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("step", choices=["batch1", "batch2", "replay", "poison", "pruning", "analytics", "status", "all"])
    ap.add_argument("--batches", type=Path, default=ROOT / "data/batches")
    add_aws_args(ap)
    args = ap.parse_args()
    if args.step in {"batch1", "batch2", "replay", "all"}:
        require_batches(args.batches)
    aws = session(args)
    getattr(Demo(aws, stack_outputs(aws, args.project), args.batches), args.step)()
