"""Deterministic identifiers.

The same S3 object version always produces the same ID, so retries, redrives and duplicate
events agree without any lookup.
"""

import json
import uuid

# Fixed forever: changing it would change every ID and defeat duplicate detection.
_NAMESPACE = uuid.UUID("6f0c2f0e-6a53-5d0e-9d6b-3c1f6b0f7a11")


def correlation_id_for_object(bucket: str, key: str, version_id: str) -> str:
    # JSON encoding keeps field boundaries unambiguous for any legal S3 key.
    return str(uuid.uuid5(_NAMESPACE, json.dumps(["s3", bucket, key, version_id])))


def correlation_id_for_message(message_id: str) -> str:
    """Fallback when the event is too malformed to identify an object."""
    return str(uuid.uuid5(_NAMESPACE, json.dumps(["sqs", message_id])))
