"""The dispatcher-to-worker message. It carries identity and metadata, never claim content."""

from pydantic import BaseModel, ConfigDict, Field


class ProcessingMessage(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    schema_version: str = Field(default="1.0", pattern=r"^1\.0$")
    job_id: str = Field(min_length=1)
    correlation_id: str = Field(min_length=1)
    ingestion_trace_id: str | None
    dispatch_trace_id: str | None
    # W3C trace contexts for span links. None if the sender had no trace.
    ingestion_context: str | None = Field(default=None, max_length=55)
    dispatch_context: str | None = Field(default=None, max_length=55)
    source_bucket: str = Field(min_length=3)
    source_key: str = Field(min_length=1)
    source_version_id: str = Field(min_length=1)
