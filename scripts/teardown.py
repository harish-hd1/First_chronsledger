"""Delete everything deploy.py created, including all data in the lake bucket. Cannot be undone."""
from __future__ import annotations

import argparse
import sys

from botocore.exceptions import ClientError

from aws_common import add_aws_args, session


def empty_bucket(s, name: str) -> None:
    bucket = s.resource("s3").Bucket(name)
    try:
        bucket.object_versions.delete()
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "NoSuchBucket":
            raise


def teardown(s, project: str) -> None:
    cfn = s.client("cloudformation")
    account = s.client("sts").get_caller_identity()["Account"]
    for stack, kind in ((project, "lake"), (f"{project}-bootstrap", "artifacts")):
        empty_bucket(s, f"{project}-{kind}-{account}-{s.region_name}")
        print(f"Deleting stack {stack} ...")
        cfn.delete_stack(StackName=stack)
        cfn.get_waiter("stack_delete_complete").wait(StackName=stack)
    print("Done. Nothing is left running.")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    add_aws_args(ap)
    args = ap.parse_args()
    print(f"This permanently deletes the {args.project} stacks and all data in them.")
    if input(f"Type {args.project} to confirm: ") != args.project:
        sys.exit("Cancelled.")
    teardown(session(args), args.project)
