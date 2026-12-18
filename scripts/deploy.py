"""Create or update the whole AWS stack. Safe to run again at any time."""
from __future__ import annotations

import argparse
import hashlib
import io
import re
import sys
import zipfile

from botocore.exceptions import ClientError, WaiterError

from aws_common import add_aws_args, session, stack_outputs
from common import ROOT, heading

PREFERRED_LAYER = "/aws/service/aws-sdk-pandas/3.11.0/py3.12/x86_64/layer-arn"


def build_package() -> bytes:
    """Zip src/ deterministically, so unchanged code gives the same S3 key and no redeploy."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as archive:
        for path in sorted((ROOT / "src").rglob("*.py")):
            info = zipfile.ZipInfo(path.relative_to(ROOT / "src").as_posix(), (2020, 1, 1, 0, 0, 0))
            info.external_attr = 0o644 << 16
            archive.writestr(info, path.read_bytes().replace(b"\r\n", b"\n"), zipfile.ZIP_DEFLATED)
    return buf.getvalue()


def find_layer(ssm) -> str:
    """Name of the public SSM parameter for AWS's pandas layer (the pinned one, else the newest)."""
    found = {}
    pages = ssm.get_paginator("get_parameters_by_path").paginate(
        Path="/aws/service/aws-sdk-pandas", Recursive=True
    )
    for page in pages:
        for parameter in page["Parameters"]:
            match = re.search(r"/(\d+)\.(\d+)\.(\d+)/py3\.12/x86_64/layer-arn$", parameter["Name"])
            if match:
                found[tuple(map(int, match.groups()))] = parameter["Name"]
    if not found:
        sys.exit("No AWS SDK for pandas layer for Python 3.12 is published in this region. Try ap-south-1.")
    return PREFERRED_LAYER if PREFERRED_LAYER in found.values() else found[max(found)]


def deploy_stack(cfn, name: str, template: str, parameters: dict[str, str], capabilities: list[str]) -> None:
    body = (ROOT / "infra" / template).read_text(encoding="utf-8")
    kwargs = {
        "StackName": name,
        "TemplateBody": body,
        "Parameters": [{"ParameterKey": k, "ParameterValue": v} for k, v in parameters.items()],
        "Capabilities": capabilities,
        "Tags": [{"Key": "project", "Value": parameters["ProjectName"]}],
    }
    try:
        status = cfn.describe_stacks(StackName=name)["Stacks"][0]["StackStatus"]
    except ClientError:
        status = None
    if status in {"ROLLBACK_COMPLETE", "ROLLBACK_FAILED"}:
        sys.exit(f"Stack {name} is in {status} after a failed first creation. Run scripts/teardown.py, then retry.")

    try:
        if status is None:
            print(f"Creating {name} (a few minutes) ...")
            cfn.create_stack(**kwargs)
            waiter = cfn.get_waiter("stack_create_complete")
        else:
            print(f"Updating {name} ...")
            cfn.update_stack(**kwargs)
            waiter = cfn.get_waiter("stack_update_complete")
    except ClientError as exc:
        if "No updates are to be performed" in str(exc):
            print(f"{name} is already up to date.")
            return
        raise
    try:
        waiter.wait(StackName=name, WaiterConfig={"Delay": 5, "MaxAttempts": 180})
    except WaiterError:
        print(f"\n{name} failed. Reasons:", file=sys.stderr)
        for event in cfn.describe_stack_events(StackName=name)["StackEvents"]:
            if event.get("ResourceStatus", "").endswith("FAILED"):
                print(f"  {event['LogicalResourceId']}: {event.get('ResourceStatusReason')}", file=sys.stderr)
        sys.exit(1)
    print(f"{name} is ready.")


def deploy(s, project: str, email: str = "") -> dict[str, str]:
    cfn = s.client("cloudformation")
    deploy_stack(cfn, f"{project}-bootstrap", "bootstrap.yaml", {"ProjectName": project}, [])
    bucket = stack_outputs(s, f"{project}-bootstrap")["ArtifactBucketName"]

    package = build_package()
    key = f"lambda/{hashlib.sha256(package).hexdigest()[:16]}.zip"
    s.client("s3").put_object(Bucket=bucket, Key=key, Body=package)

    layer = find_layer(s.client("ssm"))
    print(f"Lambda layer: {layer}")
    parameters = {
        "ProjectName": project,
        "CodeBucket": bucket,
        "CodeKey": key,
        "PandasLayerArn": layer,
        "AlarmEmail": email,
    }
    deploy_stack(cfn, project, "template.yaml", parameters, ["CAPABILITY_IAM"])
    return stack_outputs(s, project)


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    add_aws_args(ap)
    ap.add_argument("--alarm-email", default="", help="notify this address when something is dead-lettered")
    args = ap.parse_args()
    outputs = deploy(session(args), args.project, args.alarm_email)
    heading("Stack outputs")
    for name, value in sorted(outputs.items()):
        print(f"{name:24} {value}")
