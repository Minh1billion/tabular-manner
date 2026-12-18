"""S3 storage of resources as objects, with staging and multipart upload for run-scoped writes."""

import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from typing import Any

import polars as pl
import pyarrow.parquet as pq

from ...application.ports.resource_storage_repository import ResourceStorageRepository
from ...domain.bucket import check_bucket_name
from ..commit_scope import current_scope
from ..s3.config import build_boto3_client, build_storage_options


class _MultipartBuffer:
    """Write-only in-memory stream that collects Parquet bytes until a multipart part can be uploaded."""

    def __init__(self):
        """Start with an empty buffer.

        Returns:
            None: nothing.
        """
        self._pending = bytearray()
        # pyarrow needs a file-like object; this one reports tell() but cannot seek, so bytes are sent strictly in
        # order.
        self._pos = 0
        self.closed = False

    def write(self, data: bytes) -> int:
        """Append bytes to the buffer.

        Args:
            data (bytes): bytes written by the Parquet writer

        Returns:
            int: number of bytes accepted.
        """
        self._pending.extend(data)
        self._pos += len(data)
        return len(data)

    def tell(self) -> int:
        """Report how many bytes were written in total.

        Returns:
            int: total bytes written, including those already drained.
        """
        return self._pos

    def writable(self) -> bool:
        """Declare the stream writable.

        Returns:
            bool: always True.
        """
        return True

    def readable(self) -> bool:
        """Declare the stream not readable.

        Returns:
            bool: always False.
        """
        return False

    def seekable(self) -> bool:
        """Declare the stream not seekable.

        Returns:
            bool: always False.
        """
        return False

    def flush(self) -> None:
        """Do nothing; data is only sent when a part is full.

        Returns:
            None: nothing.
        """
        pass

    def close(self) -> None:
        """Mark the stream as closed.

        Returns:
            None: nothing.
        """
        self.closed = True

    def pending_size(self) -> int:
        """Size of the bytes not yet uploaded.

        Returns:
            int: buffered byte count.
        """
        return len(self._pending)

    def drain(self) -> bytes:
        """Take all buffered bytes and empty the buffer.

        Returns:
            bytes: the buffered data.
        """
        data = bytes(self._pending)
        self._pending.clear()
        return data


class S3ResourceStorageRepository(ResourceStorageRepository):
    """Stores resources as S3 objects under `<root_prefix>/<bucket>/<namespace>/<key>`."""

    supports_streaming_write = True
    # S3 multipart uploads require every part except the last to be at least 5 MiB.
    MIN_PART_SIZE = 5 * 1024 * 1024

    def __init__(
        self,
        bucket_name: str,
        root_prefix: str = "",
        namespace: str = "",
        region: str = "us-east-1",
        endpoint_url: str | None = None,
        access_key_id: str | None = None,
        secret_access_key: str | None = None,
        allow_http: bool = False,
        path_style: bool = True,
    ):
        """Create the S3 client and the Polars storage options.

        Args:
            bucket_name (str): S3 bucket
            root_prefix (str): key prefix inside the bucket
            namespace (str): folder name inside each bucket prefix
            region (str): S3 region
            endpoint_url (str | None): custom endpoint
            access_key_id (str | None): access key
            secret_access_key (str | None): secret key
            allow_http (bool): allow plain-HTTP endpoints
            path_style (bool): use path-style URLs

        Returns:
            None: nothing.
        """
        self._bucket_name = bucket_name
        self._root_prefix = root_prefix.strip("/")
        self._namespace = namespace.strip("/")
        self._storage_options = build_storage_options(
            region=region,
            endpoint_url=endpoint_url,
            access_key_id=access_key_id,
            secret_access_key=secret_access_key,
            allow_http=allow_http,
            path_style=path_style,
        )
        self._client = build_boto3_client(
            region=region,
            endpoint_url=endpoint_url,
            access_key_id=access_key_id,
            secret_access_key=secret_access_key,
            path_style=path_style,
        )

    @property
    def storage_options(self) -> dict[str, str] | None:
        """Options Polars needs to reach the bucket.

        Returns:
            dict[str, str]: object_store options with region, endpoint and credentials.
        """
        return self._storage_options

    def close(self) -> None:
        """Close the S3 client if it supports closing.

        Returns:
            None: nothing.
        """
        if hasattr(self._client, "close"):
            self._client.close()

    def resolve_write_path(self, key: str, bucket: str | None = None) -> str:
        """Get the S3 URI of a key.

        Args:
            key (str): object name
            bucket (str | None): target bucket

        Returns:
            str: 's3://bucket/key' URI; raises ValueError for an empty key.
        """
        object_key = self._resolve_key(key, bucket)
        return f"s3://{self._bucket_name}/{object_key}"

    @contextmanager
    def write_target(self, key: str, bucket: str | None = None) -> Iterator[str]:
        """Provide a URI to write to; inside a run it is a staging object copied to the real key on commit.

        Args:
            key (str): object name
            bucket (str | None): target bucket

        Yields:
            str: 's3://' URI to write to.
        """
        # Inside a run, data goes to a staging key and is copied to the real key only on commit; outside a run it is
        # written directly.
        scope = current_scope()
        if scope is None:
            yield self.resolve_write_path(key, bucket)
            return

        object_key = self._resolve_key(key, bucket)
        staging_key = self._staging_key()

        def finalize() -> None:
            """Copy the staging object to the real key, then delete the staging object.

            Returns:
                None: nothing.
            """
            self._client.copy({"Bucket": self._bucket_name, "Key": staging_key}, self._bucket_name, object_key)
            self._client.delete_object(Bucket=self._bucket_name, Key=staging_key)

        def abort() -> None:
            """Delete the staging object.

            Returns:
                None: nothing.
            """
            self._client.delete_object(Bucket=self._bucket_name, Key=staging_key)

        succeeded = False
        try:
            yield f"s3://{self._bucket_name}/{staging_key}"
            succeeded = True
        finally:
            if succeeded:
                scope.defer(finalize, abort)
            else:
                abort()

    def save_streaming(
        self,
        key: str,
        lf: pl.LazyFrame,
        total: int | None,
        chunk_size: int,
        bucket: str | None = None,
    ) -> Iterator[dict[str, Any]]:
        """Write Parquet batch by batch through a multipart upload.

        Args:
            key (str): object name
            lf (pl.LazyFrame): data to write
            total (int | None): expected rows
            chunk_size (int): rows per batch
            bucket (str | None): target bucket

        Yields:
            dict[str, Any]: {'processed', 'total'} after each batch.
        """
        object_key = self._resolve_key(key, bucket)
        buffer = _MultipartBuffer()
        writer: pq.ParquetWriter | None = None
        upload_id: str | None = None
        parts: list[dict[str, Any]] = []
        part_number = 1
        processed = 0
        wrote_any_batch = False

        def flush_part(final: bool = False) -> None:
            """Upload the buffered bytes as one part when enough have accumulated.

            Args:
                final (bool): upload whatever is left, even below the minimum part size

            Returns:
                None: nothing.
            """
            nonlocal part_number
            if buffer.pending_size() == 0:
                return
            if not final and buffer.pending_size() < self.MIN_PART_SIZE:
                return
            data = buffer.drain()
            response = self._client.upload_part(
                Bucket=self._bucket_name,
                Key=object_key,
                UploadId=upload_id,
                PartNumber=part_number,
                Body=data,
            )
            parts.append({"ETag": response["ETag"], "PartNumber": part_number})
            part_number += 1

        def abort_upload() -> None:
            """Abort the multipart upload, dropping the parts already sent.

            Returns:
                None: nothing.
            """
            self._client.abort_multipart_upload(Bucket=self._bucket_name, Key=object_key, UploadId=upload_id)

        try:
            for batch in lf.collect_batches(chunk_size=chunk_size):
                if not wrote_any_batch:
                    wrote_any_batch = True
                    # The upload starts when the first batch arrives, so empty data never opens one.
                    upload = self._client.create_multipart_upload(Bucket=self._bucket_name, Key=object_key)
                    upload_id = upload["UploadId"]
                table = batch.to_arrow()
                if writer is None:
                    writer = pq.ParquetWriter(buffer, table.schema)
                writer.write_table(table)
                processed += batch.height
                flush_part()
                yield {"processed": processed, "total": total}
            if writer is not None:
                writer.close()
                flush_part(final=True)
        # Aborting removes the parts already uploaded, so S3 does not keep an unfinished upload.
        except BaseException:
            if writer is not None:
                writer.close()
            if upload_id is not None:
                abort_upload()
            raise

        if not wrote_any_batch:
            # No batches means the data is empty, so a normal write produces the empty object instead.
            with self.write_target(key, bucket) as target:
                lf.sink_parquet(target, storage_options=self.storage_options)
            return

        def finalize() -> None:
            """Complete the multipart upload so the object becomes visible.

            Returns:
                None: nothing.
            """
            self._client.complete_multipart_upload(
                Bucket=self._bucket_name,
                Key=object_key,
                UploadId=upload_id,
                MultipartUpload={"Parts": parts},
            )

        scope = current_scope()
        if scope is None:
            finalize()
        else:
            # Inside a run the upload is completed only on commit; until then the object stays invisible.
            scope.defer(finalize, abort_upload)

    def get_object(self, key: str, bucket: str | None = None) -> str:
        """Check that an object exists and return its URI.

        Args:
            key (str): object name
            bucket (str | None): bucket holding it

        Returns:
            str: 's3://bucket/key' URI; raises KeyError if missing.
        """
        object_key = self._resolve_key(key, bucket)
        try:
            self._client.head_object(Bucket=self._bucket_name, Key=object_key)
        except self._client.exceptions.ClientError as exc:
            raise KeyError(f"No resource found under key '{key}'") from exc
        return f"s3://{self._bucket_name}/{object_key}"

    def list(self, bucket: str | None = None) -> list[str]:
        """List the objects of a bucket prefix.

        Args:
            bucket (str | None): bucket to list

        Returns:
            list[str]: names relative to the prefix, sorted.
        """
        prefix = self._resolve_prefix(bucket)
        paginator = self._client.get_paginator("list_objects_v2")
        names = []
        for page in paginator.paginate(Bucket=self._bucket_name, Prefix=prefix):
            for obj in page.get("Contents", []):
                names.append(obj["Key"][len(prefix) :])
        return sorted(names)

    def delete(self, key: str, bucket: str | None = None) -> None:
        """Delete an object.

        Args:
            key (str): object name
            bucket (str | None): bucket holding it

        Returns:
            None: nothing; raises KeyError if missing.
        """
        object_key = self._resolve_key(key, bucket)
        try:
            self._client.head_object(Bucket=self._bucket_name, Key=object_key)
        except self._client.exceptions.ClientError as exc:
            raise KeyError(f"No resource found under key '{key}'") from exc
        self._client.delete_object(Bucket=self._bucket_name, Key=object_key)

    def cleanup_stale(self, older_than: timedelta) -> int:
        """Delete stale staging objects and abort stale unfinished multipart uploads.

        Args:
            older_than (timedelta): minimum age of what is removed

        Returns:
            int: number of items removed.
        """
        cutoff = datetime.now(timezone.utc) - older_than
        removed = 0

        objects = self._client.get_paginator("list_objects_v2")
        for page in objects.paginate(Bucket=self._bucket_name, Prefix=f"{self._staging_prefix()}/"):
            for obj in page.get("Contents", []):
                if obj["LastModified"] < cutoff:
                    self._client.delete_object(Bucket=self._bucket_name, Key=obj["Key"])
                    removed += 1

        uploads = self._client.get_paginator("list_multipart_uploads")
        root = f"{self._root_prefix}/" if self._root_prefix else ""
        for page in uploads.paginate(Bucket=self._bucket_name, Prefix=root):
            for upload in page.get("Uploads", []):
                if upload["Initiated"] < cutoff and self._is_engine_key(upload["Key"]):
                    self._client.abort_multipart_upload(
                        Bucket=self._bucket_name, Key=upload["Key"], UploadId=upload["UploadId"]
                    )
                    removed += 1
        return removed

    def _staging_prefix(self) -> str:
        """Key prefix under which staging objects live.

        Returns:
            str: '<root_prefix>/.staging' without empty parts.
        """
        return "/".join(segment for segment in (self._root_prefix, ".staging") if segment)

    def _staging_key(self) -> str:
        """Create a unique staging key.

        Returns:
            str: key under the staging prefix.
        """
        return f"{self._staging_prefix()}/{uuid.uuid4().hex}"

    def _resolve_key(self, key: str, bucket: str | None = None) -> str:
        """Build the full object key.

        Args:
            key (str): object name
            bucket (str | None): bucket name

        Returns:
            str: key without empty parts; raises ValueError for an empty key.
        """
        if not key or not key.strip():
            raise ValueError("'key' must not be empty")
        bucket = check_bucket_name(bucket)
        segments = [segment for segment in (self._root_prefix, bucket, self._namespace, key) if segment]
        return "/".join(segments)

    def _resolve_prefix(self, bucket: str | None = None) -> str:
        """Build the prefix used to list a bucket.

        Args:
            bucket (str | None): bucket name

        Returns:
            str: prefix ending with '/', or '' when there is none.
        """
        bucket = check_bucket_name(bucket)
        segments = [segment for segment in (self._root_prefix, bucket, self._namespace) if segment]
        prefix = "/".join(segments)
        return f"{prefix}/" if prefix else ""

    def _is_engine_key(self, object_key: str) -> bool:
        # The bucket may be shared, so only uploads to staging or the resource namespace are ours.
        """Tell whether an upload belongs to the engine, as the bucket may be shared.

        Args:
            object_key (str): key of the upload

        Returns:
            bool: True for staging keys and keys inside the resource namespace.
        """
        if object_key.startswith(f"{self._staging_prefix()}/"):
            return True
        return not self._namespace or f"/{self._namespace}/" in f"/{object_key}"
