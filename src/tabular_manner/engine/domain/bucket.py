import re

_BUCKET_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}")


def check_bucket_name(bucket: str | None) -> str | None:
    if not bucket:
        return bucket
    if not isinstance(bucket, str) or _BUCKET_NAME.fullmatch(bucket) is None:
        raise ValueError(f"Invalid bucket name '{bucket}'")
    return bucket
