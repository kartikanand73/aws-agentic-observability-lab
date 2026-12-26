"""List uploaded claims that never became a job, and optionally ingest them.

uv run python -m scripts.recover_missing            # list only
uv run python -m scripts.recover_missing --recover  # send them to the ingestion queue

Recovery sends the event S3 should have sent, for each missing file only, through the normal
queue. If a job appears in the meantime, the conditional write ignores the extra event.
"""

import json
import sys
import uuid
from datetime import UTC, datetime
from typing import Any

from scripts._common import ROOT, connect, outputs, parser

sys.path.insert(0, str(ROOT / "src"))
from reconciler.intake import FileVersion, IntakeChecker, IntakeSettings  # noqa: E402
from shared.structured_logging import get_logger  # noqa: E402


def recovery_event(bucket: str, version: FileVersion) -> dict[str, Any]:
    return {
        "version": "0",
        "id": f"recovery-{uuid.uuid4()}",
        "source": "aws.s3",
        "detail-type": "Object Created",
        "time": version.uploaded_at.isoformat(),
        "detail": {
            "bucket": {"name": bucket},
            "object": {"key": version.key, "version-id": version.version_id, "size": version.size},
        },
    }


def recover(sqs: Any, queue_url: str, bucket: str, missing: list[FileVersion], limit: int) -> int:
    for version in missing[:limit]:
        body = json.dumps(recovery_event(bucket, version))
        sqs.send_message(QueueUrl=queue_url, MessageBody=body)
    return min(len(missing), limit)


def main() -> None:
    cli = parser("Find and recover claims that were never ingested")
    cli.add_argument("--recover", action="store_true", help="send the missing files again")
    cli.add_argument("--limit", type=int, default=20, help="most files to recover in one run")
    cli.add_argument("--lookback-hours", type=int, default=168)
    cli.add_argument("--grace-seconds", type=int, default=900)
    args = cli.parse_args()
    session, _ = connect(args)
    out = outputs(session, args.env)
    checker = IntakeChecker(
        session.client("s3"),
        session.resource("dynamodb").Table(out["TableName"]),
        out["BucketName"],
        "claims/incoming/",
        IntakeSettings(args.grace_seconds, args.lookback_hours, 100_000),
        lambda: datetime.now(UTC),
        get_logger(),
    )
    report = checker.find_missing()
    print(
        f"{report.listed} versions listed, {report.eligible} checked, {len(report.missing)} missing"
    )
    for version in report.missing:
        print(f"  {version.job_id}  {version.uploaded_at:%Y-%m-%d %H:%M}  {version.key}")
    if args.recover and report.missing:
        sent = recover(
            session.client("sqs"), out["QueueUrl"], out["BucketName"], report.missing, args.limit
        )
        print(f"Sent {sent} to the ingestion queue")


if __name__ == "__main__":
    main()
