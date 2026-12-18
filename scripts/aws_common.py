"""Helpers for the scripts that talk to AWS. Credentials come from the standard AWS chain only."""
from __future__ import annotations

import sys
import time

import boto3
from botocore.exceptions import ClientError

from common import PROJECT


def session(args) -> boto3.Session:
    s = boto3.Session(profile_name=args.profile, region_name=args.region)
    if not s.region_name:
        sys.exit("No AWS region. Pass --region ap-south-1 or run `aws configure`.")
    if s.get_credentials() is None:
        sys.exit("No AWS credentials found. Run `aws configure` first.")
    return s


def add_aws_args(parser) -> None:
    parser.add_argument("--region", help="AWS region (default: from your AWS config)")
    parser.add_argument("--profile", help="AWS profile (default: from your AWS config)")
    parser.add_argument("--project", default=PROJECT, help="name prefix and stack name")


def stack_outputs(s: boto3.Session, stack: str) -> dict[str, str]:
    try:
        found = s.client("cloudformation").describe_stacks(StackName=stack)["Stacks"][0]
    except ClientError:
        sys.exit(f"Stack {stack} not found in {s.region_name}. Run: python scripts/deploy.py")
    return {o["OutputKey"]: o["OutputValue"] for o in found.get("Outputs", [])}


def run_athena(s: boto3.Session, out: dict, statement: str) -> tuple[list[str], list[tuple], int]:
    """Run one statement; return columns, rows and bytes scanned."""
    athena = s.client("athena")
    query_id = athena.start_query_execution(
        QueryString=statement,
        QueryExecutionContext={"Database": out["DatabaseName"]},
        WorkGroup=out["WorkGroupName"],
    )["QueryExecutionId"]
    while True:
        execution = athena.get_query_execution(QueryExecutionId=query_id)["QueryExecution"]
        state = execution["Status"]["State"]
        if state == "SUCCEEDED":
            break
        if state in {"FAILED", "CANCELLED"}:
            sys.exit(f"Athena query {state}: {execution['Status'].get('StateChangeReason')}\n{statement}")
        time.sleep(1)
    rows = []
    for page in athena.get_paginator("get_query_results").paginate(QueryExecutionId=query_id):
        rows += [tuple(c.get("VarCharValue") for c in r["Data"]) for r in page["ResultSet"]["Rows"]]
    header = list(rows[0]) if rows else []
    return header, rows[1:], execution.get("Statistics", {}).get("DataScannedInBytes", 0)
