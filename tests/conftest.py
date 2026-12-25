import os

# Set before any application import. Fake credentials guarantee tests never reach AWS.
os.environ.update(
    AWS_ACCESS_KEY_ID="testing",
    AWS_SECRET_ACCESS_KEY="testing",  # noqa: S106
    AWS_DEFAULT_REGION="us-east-1",
    TABLE_NAME="ai-obs-test-jobs",
    ENVIRONMENT="test",
    MAX_OBJECT_BYTES="1048576",
    POWERTOOLS_SERVICE_NAME="ai-obs-test-ingestion",
    POWERTOOLS_TRACE_DISABLED="true",
)
os.environ.pop("AWS_PROFILE", None)
