import io
import json
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import boto3
import pytest
from moto import mock_aws

from ingestion import handler as handler_module

CLAIMS_DIR = Path(__file__).resolve().parents[2] / "data" / "claims"
BUCKET = "ai-obs-test-claims"


@dataclass
class FakeContext:
    function_name: str = "ai-obs-test-ingestion"
    memory_limit_in_mb: int = 512
    invoked_function_arn: str = "arn:aws:lambda:us-east-1:123456789012:function:test"
    aws_request_id: str = "request-1"


class Lab:
    """In-memory S3 and DynamoDB plus helpers to build SQS batches."""

    def __init__(self) -> None:
        self.s3 = boto3.client("s3")
        self.s3.create_bucket(Bucket=BUCKET)
        self.s3.put_bucket_versioning(Bucket=BUCKET, VersioningConfiguration={"Status": "Enabled"})
        self.table = boto3.resource("dynamodb").create_table(
            TableName="ai-obs-test-jobs",
            KeySchema=[{"AttributeName": "job_id", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "job_id", "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
        )

    def upload(self, body: bytes, name: str = "claim.json") -> dict[str, Any]:
        key = f"claims/incoming/{name}"
        put = self.s3.put_object(Bucket=BUCKET, Key=key, Body=body)
        return {
            "version": "0",
            "id": f"event-{put['VersionId']}",
            "detail-type": "Object Created",
            "source": "aws.s3",
            "account": "123456789012",
            "time": "2026-12-24T12:00:00Z",
            "region": "us-east-1",
            "detail": {
                "bucket": {"name": BUCKET},
                "object": {"key": key, "size": len(body), "version-id": put["VersionId"]},
            },
        }

    def run(self, *bodies: Any) -> list[str]:
        """Invoke the handler; return the failed message IDs (m0, m1, ...)."""
        records = [
            {
                "messageId": f"m{i}",
                "receiptHandle": "r",
                "body": body if isinstance(body, str) else json.dumps(body),
                "attributes": {"ApproximateReceiveCount": "1"},
                "messageAttributes": {},
                "eventSource": "aws:sqs",
                "eventSourceARN": "arn:aws:sqs:us-east-1:123456789012:q",
                "awsRegion": "us-east-1",
            }
            for i, body in enumerate(bodies)
        ]
        response = handler_module.handler({"Records": records}, FakeContext())  # type: ignore[arg-type]
        return [f["itemIdentifier"] for f in response["batchItemFailures"]]

    def jobs(self) -> list[dict[str, Any]]:
        return self.table.scan()["Items"]


@pytest.fixture
def lab() -> Iterator[Lab]:
    with mock_aws():
        handler_module.get_service.cache_clear()
        yield Lab()
    handler_module.get_service.cache_clear()


@pytest.fixture
def claim() -> dict[str, Any]:
    path = CLAIMS_DIR / "02-professional-multi-line.json"
    return json.loads(path.read_text(encoding="utf-8"))


class LogCapture:
    def __init__(self, stream: io.StringIO) -> None:
        self._stream = stream

    @property
    def text(self) -> str:
        return self._stream.getvalue()

    def lines(self, message: str | None = None) -> list[dict[str, Any]]:
        entries = [json.loads(line) for line in self.text.splitlines()]
        return [e for e in entries if message is None or e["message"] == message]


@pytest.fixture
def logs() -> Iterator[LogCapture]:
    """Swap the logger's stream: it binds stdout at import, so capsys would see nothing."""
    stream = io.StringIO()
    handler = handler_module.logger.registered_handler
    previous = handler.setStream(stream)  # type: ignore[attr-defined]
    yield LogCapture(stream)
    handler.setStream(previous)  # type: ignore[attr-defined]
