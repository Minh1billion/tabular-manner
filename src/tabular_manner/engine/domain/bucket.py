"""Validation of bucket names."""

import re

# Only letters, digits, '_' and '-' are allowed, so a name can never act as a path or S3 key separator.
_BUCKET_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}")


def check_bucket_name(bucket: str | None) -> str | None:
    """Validate a bucket name.

    Args:
        bucket (str | None): name to check, empty or None means the default bucket

    Returns:
        str | None: the same value if valid; raises ValueError for an invalid name.
    """
    if not bucket:
        return bucket
    if not isinstance(bucket, str) or _BUCKET_NAME.fullmatch(bucket) is None:
        raise ValueError(f"Invalid bucket name '{bucket}'")
    return bucket
