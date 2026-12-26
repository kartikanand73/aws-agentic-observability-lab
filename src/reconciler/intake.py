"""Finds uploaded claim files that never became a job.

Every file version has one predictable job ID, so a missing record can be detected without any extra
bookkeeping: list the versions, compute their IDs, and look them up.

It only reports. scripts/recover_missing.py sends the chosen files through the normal ingestion
queue again, where the conditional write still allows one job per version.
"""

from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

from aws_lambda_powertools import Logger

from shared import metrics
from shared.correlation import correlation_id_for_object
from shared.structured_logging import log_context
from shared.tracing import record_span

LOOKUP_BATCH = 100  # the BatchGetItem limit


@dataclass(frozen=True)
class IntakeSettings:
    grace_seconds: int  # ingestion retries for up to 7.5 minutes before giving up
    lookback_hours: int
    max_versions: int
    max_logged: int = 100


@dataclass(frozen=True)
class FileVersion:
    key: str
    version_id: str
    size: int
    uploaded_at: datetime
    job_id: str


@dataclass
class IntakeReport:
    listed: int = 0
    eligible: int = 0
    missing: list[FileVersion] = field(default_factory=list)
    complete: bool = True


class IntakeChecker:
    def __init__(
        self,
        s3_client: Any,
        table: Any,
        bucket: str,
        prefix: str,
        settings: IntakeSettings,
        now: Callable[[], datetime],
        logger: Logger,
    ) -> None:
        self._s3 = s3_client
        self._table = table
        self._bucket = bucket
        self._prefix = prefix
        self._settings = settings
        self._now = now
        self._logger = logger

    def find_missing(self, has_time: Callable[[], bool] = lambda: True) -> IntakeReport:
        report = IntakeReport()
        batch: list[FileVersion] = []
        for version in self._eligible(report, has_time):
            batch.append(version)
            if len(batch) == LOOKUP_BATCH:
                report.missing += self._without_job(batch)
                batch = []
        if batch:
            report.missing += self._without_job(batch)
        return report

    def run(self, has_time: Callable[[], bool] = lambda: True) -> IntakeReport:
        with record_span("find_missing_ingestions"):
            report = self.find_missing(has_time)
        for version in report.missing[: self._settings.max_logged]:
            with log_context(
                self._logger, correlation_id=version.job_id, job_id=version.job_id
            ) as emit:
                emit(
                    "missing_ingestion_detected",
                    level="warning",
                    source_key=version.key,
                    source_version_id=version.version_id,
                    age_seconds=int((self._now() - version.uploaded_at).total_seconds()),
                    recovery="scripts.recover_missing",
                )
        if not report.complete:
            # A partial count could hide a problem, so publish none.
            self._logger.error(
                "intake_check_incomplete", event="intake_check_incomplete", listed=report.listed
            )
            return report
        metrics.record({"MissingIngestions": len(report.missing)})
        return report

    def _eligible(
        self, report: IntakeReport, has_time: Callable[[], bool]
    ) -> Iterator[FileVersion]:
        """Claim files old enough to have been ingested and recent enough to matter."""
        now = self._now()
        newest = now - timedelta(seconds=self._settings.grace_seconds)
        oldest = now - timedelta(hours=self._settings.lookback_hours)
        pages = self._s3.get_paginator("list_object_versions").paginate(
            Bucket=self._bucket, Prefix=self._prefix
        )
        for page in pages:
            for item in page.get("Versions", []):
                if report.listed >= self._settings.max_versions or not has_time():
                    report.complete = False
                    return
                report.listed += 1
                key, uploaded_at = item["Key"], item["LastModified"]
                if not key.endswith(".json") or not oldest <= uploaded_at <= newest:
                    continue
                report.eligible += 1
                version_id = item["VersionId"]
                job_id = correlation_id_for_object(self._bucket, key, version_id)
                yield FileVersion(key, version_id, item["Size"], uploaded_at, job_id)

    def _without_job(self, versions: list[FileVersion]) -> list[FileVersion]:
        keys = [{"job_id": v.job_id} for v in versions]
        request = {
            self._table.name: {
                "Keys": keys,
                "ProjectionExpression": "job_id",
                "ConsistentRead": True,
            }
        }
        found: set[str] = set()
        for _ in range(5):
            response = self._table.meta.client.batch_get_item(RequestItems=request)
            found |= {i["job_id"] for i in response["Responses"].get(self._table.name, [])}
            request = response.get("UnprocessedKeys", {})
            if not request:
                return [v for v in versions if v.job_id not in found]
        # Unread is not missing: reporting these would be a false alarm.
        raise RuntimeError("job_lookup_incomplete")
