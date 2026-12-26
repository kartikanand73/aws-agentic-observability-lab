"""Run a FAILED job again, after its cause is fixed.

uv run python -m scripts.replay_job <correlation id> [--clear-dlq]

FAILED is final, so this never edits the failed job. It copies the exact claim file version to
claims/incoming/replay/<correlation id>/, which starts a new job through the normal pipeline. The
new job stores `replay_of`, so both stay on record.
"""

import json
import sys
import time
from typing import Any

from botocore.exceptions import ClientError

from scripts._common import ROOT, connect, outputs, parser

sys.path.insert(0, str(ROOT / "src"))
from shared.correlation import correlation_id_for_object  # noqa: E402


class ReplayRefusedError(Exception):
    pass


def replay(s3: Any, table: Any, job_id: str, *, again: bool = False) -> tuple[str, str]:
    """Return the new correlation ID and the key of the copy."""
    job = table.get_item(Key={"job_id": job_id}, ConsistentRead=True).get("Item")
    if job is None:
        raise ReplayRefusedError("no job has this correlation ID")
    if job["status"] != "FAILED":
        raise ReplayRefusedError(f"the job is {job['status']}; only FAILED jobs can be replayed")
    bucket = job["source_bucket"]
    key = f"claims/incoming/replay/{job_id}/{job['source_key'].rsplit('/', 1)[-1]}"
    if not again:
        try:
            s3.head_object(Bucket=bucket, Key=key)
        except ClientError as error:
            if error.response["ResponseMetadata"]["HTTPStatusCode"] != 404:
                raise
        else:
            raise ReplayRefusedError("already replayed; use --again to run it once more")
    source = {"Bucket": bucket, "Key": job["source_key"], "VersionId": job["source_version_id"]}
    version = s3.copy_object(Bucket=bucket, Key=key, CopySource=source)["VersionId"]
    return correlation_id_for_object(bucket, key, version), key


def clear_dead_letter(sqs: Any, queue_url: str, job_id: str, *, wait_seconds: int = 40) -> int:
    """Delete this job's messages. Others stay, and reappear after 30 seconds."""
    deleted = 0
    seen: set[str] = set()
    deadline = time.monotonic() + wait_seconds
    while True:
        response = sqs.receive_message(
            QueueUrl=queue_url, MaxNumberOfMessages=10, WaitTimeSeconds=1, VisibilityTimeout=30
        )
        messages = response.get("Messages", [])
        for message in messages:
            try:
                owner = json.loads(message["Body"]).get("job_id")
            except (ValueError, AttributeError):
                owner = None
            if owner == job_id:
                sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=message["ReceiptHandle"])
                deleted += 1
        new = {m["MessageId"] for m in messages} - seen
        seen |= new
        if not new and (deleted or time.monotonic() >= deadline):
            return deleted


def main() -> None:
    cli = parser("Replay a failed job")
    cli.add_argument("correlation_id")
    cli.add_argument("--again", action="store_true", help="allow a second replay")
    cli.add_argument("--clear-dlq", action="store_true", help="also delete its dead letter")
    args = cli.parse_args()
    session, _ = connect(args)
    out = outputs(session, args.env)
    table = session.resource("dynamodb").Table(out["TableName"])
    try:
        new_id, key = replay(session.client("s3"), table, args.correlation_id, again=args.again)
    except ReplayRefusedError as error:
        sys.exit(f"Not replayed: {error}")
    print(f"Copied to {key}\nNew correlation ID: {new_id}")
    if args.clear_dlq:
        count = clear_dead_letter(
            session.client("sqs"), out["ProcessingDlqUrl"], args.correlation_id
        )
        print(f"Dead letters deleted: {count}")


if __name__ == "__main__":
    main()
