"""Deploy the real templates to a mocked AWS and drive the real Lambda handler through SQS.

moto does not emulate bucket settings, Glue tables, Athena, alarms or IAM enforcement from CloudFormation.
Those parts are covered statically by cfn-lint and test_infra.py, not here.
"""
import json
from types import SimpleNamespace

import boto3
import pytest
from moto import mock_aws
from test_infra import load_template

import demo
from chronosledger import handler
from chronosledger.lock import LockTimeout, writer_lock
from deploy import build_package, deploy, find_layer
from teardown import teardown

REGION = "ap-south-1"


def mirror_bucket_settings(s, outputs) -> None:
    """moto creates the bucket but ignores its versioning and notification settings: apply the template's."""
    bucket = load_template()["LakeBucket"]["Properties"]
    queue = bucket["NotificationConfiguration"]["QueueConfigurations"][0]
    rule = queue["Filter"]["S3Key"]["Rules"][0]
    arn = s.client("sqs").get_queue_attributes(QueueUrl=outputs["IngestQueueUrl"], AttributeNames=["QueueArn"])
    s3 = s.client("s3")
    s3.put_bucket_versioning(
        Bucket=outputs["LakeBucketName"], VersioningConfiguration=bucket["VersioningConfiguration"]
    )
    s3.put_bucket_notification_configuration(
        Bucket=outputs["LakeBucketName"],
        NotificationConfiguration={
            "QueueConfigurations": [
                {
                    "QueueArn": arn["Attributes"]["QueueArn"],
                    "Events": [queue["Event"]],
                    "Filter": {"Key": {"FilterRules": [rule]}},
                }
            ]
        },
    )


@pytest.fixture
def aws(monkeypatch):
    for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"):
        monkeypatch.setenv(name, "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", REGION)
    monkeypatch.delenv("AWS_PROFILE", raising=False)
    layer = "arn:aws:lambda:ap-south-1:336392948345:layer:AWSSDKPandas-Python312:1"
    monkeypatch.setattr("deploy.find_layer", lambda ssm: "/test/layer-arn")
    with mock_aws():
        s = boto3.Session(region_name=REGION)
        s.client("ssm").put_parameter(Name="/test/layer-arn", Value=layer, Type="String")
        outputs = deploy(s, "chronosledger")
        mirror_bucket_settings(s, outputs)
        # moto would try to run the function in Docker and swallow the messages; pump() plays that role.
        mappings = s.client("lambda").list_event_source_mappings()["EventSourceMappings"]
        assert len(mappings) == 1
        s.client("lambda").update_event_source_mapping(UUID=mappings[0]["UUID"], Enabled=False)
        processor = handler.Processor(
            handler.S3Storage(outputs["LakeBucketName"]),
            s.client("sqs"),
            outputs["DeadLetterQueueUrl"],
            "chronosledger-writer-lock",
        )
        yield SimpleNamespace(session=s, out=outputs, processor=processor)


def pump(aws) -> list[str]:
    """Play the event source mapping: receive, invoke, delete what succeeded."""
    sqs, url, failures = aws.session.client("sqs"), aws.out["IngestQueueUrl"], []
    while messages := sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10).get("Messages"):
        event = {"Records": [{"messageId": m["MessageId"], "body": m["Body"]} for m in messages]}
        failed = {f["itemIdentifier"] for f in aws.processor.handle(event, 300_000)["batchItemFailures"]}
        failures += failed
        for m in messages:
            if m["MessageId"] not in failed:
                sqs.delete_message(QueueUrl=url, ReceiptHandle=m["ReceiptHandle"])
    return failures


class MockDemo(demo.Demo):
    """The demo script itself, with the mocked trigger pumped while it waits."""

    def __init__(self, aws, batches):
        super().__init__(aws.session, aws.out, batches, timeout=5, poll=0.1)
        self.aws = aws

    def _wait(self, check, what):
        pump(self.aws)
        return super()._wait(check, what)

    def show(self, name):
        return []  # moto has no SQL engine; the SQL runs on DuckDB in test_infra


def test_batches_flow_from_s3_through_sqs_to_gold(aws, batches, capsys):
    run = MockDemo(aws, batches / "batches")
    run.batch1()
    run.batch2()
    keys = aws.processor.storage.list("gold/fact_order_reconciliation/")
    assert len(keys) > 20
    before = {k: aws.processor.storage.read(k) for k in keys}
    run.replay()
    assert {k: aws.processor.storage.read(k) for k in keys} == before
    assert "PASS" in capsys.readouterr().out


def test_poison_goes_to_dlq_and_good_files_continue(aws, capsys):
    s3, sqs = aws.session.client("s3"), aws.session.client("sqs")
    s3.put_object(
        Bucket=aws.out["LakeBucketName"], Key="bronze/batch_id=0001/customers.csv",
        Body=b"customer_id,customer_unique_id,customer_city,customer_state\nc1,u1,rio,RJ\n",
    )
    MockDemo(aws, None).poison()
    out = capsys.readouterr().out
    assert "not_utf8" in out and "message_not_json" in out
    assert aws.processor.storage.list("silver/customers/")  # the neighbour was processed
    depth = sqs.get_queue_attributes(QueueUrl=aws.out["IngestQueueUrl"], AttributeNames=["All"])["Attributes"]
    assert depth["ApproximateNumberOfMessages"] == "0"


def test_transient_failure_is_retried_not_dead_lettered(aws, monkeypatch):
    def boom(*_):
        raise RuntimeError("throttled")

    monkeypatch.setattr(handler, "apply", boom)
    body = {"Records": [{"s3": {"object": {"key": "bronze/batch_id%3D0001/customers.csv"}}}]}
    aws.processor.storage.write(
        "bronze/batch_id=0001/customers.csv", b"customer_id,customer_unique_id,customer_city,customer_state\n"
    )
    result = aws.processor.handle({"Records": [{"messageId": "m1", "body": json.dumps(body)}]}, 300_000)
    assert result == {"batchItemFailures": [{"itemIdentifier": "m1"}]}
    assert "Messages" not in aws.session.client("sqs").receive_message(QueueUrl=aws.out["DeadLetterQueueUrl"])


def test_s3_test_event_is_ignored():
    assert handler.extract_objects('{"Service":"Amazon S3","Event":"s3:TestEvent"}') == []


def test_writer_lock_excludes_and_recovers(aws):
    table = "chronosledger-writer-lock"
    with writer_lock(table, lease_seconds=60, wait_seconds=0):
        with pytest.raises(LockTimeout):
            with writer_lock(table, lease_seconds=60, wait_seconds=0):
                pass
    with writer_lock(table, lease_seconds=-5, wait_seconds=0):  # an expired lease can be taken over
        with writer_lock(table, lease_seconds=60, wait_seconds=0):
            pass


def test_package_is_reproducible_and_teardown_removes_everything(aws):
    assert build_package() == build_package()
    teardown(aws.session, "chronosledger")
    assert not aws.session.client("s3").list_buckets()["Buckets"]


@pytest.mark.parametrize(
    "versions, expected", [(["3.9.1", "3.11.0", "3.12.0"], "3.11.0"), (["3.9.1", "3.12.0", "3.10.2"], "3.12.0")]
)
def test_layer_lookup_prefers_the_pinned_version_then_the_newest(versions, expected):
    names = [f"/aws/service/aws-sdk-pandas/{v}/py3.12/x86_64/layer-arn" for v in versions]
    pages = [{"Parameters": [{"Name": n}, {"Name": n.replace("x86_64", "arm64")}]} for n in names]
    ssm = SimpleNamespace(get_paginator=lambda _: SimpleNamespace(paginate=lambda **_: pages))
    assert f"/{expected}/" in find_layer(ssm)
