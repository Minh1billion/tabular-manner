"""Builders for S3 clients and for the storage options that Polars needs."""

import boto3
from botocore.client import Config


def build_boto3_client(
    region: str,
    endpoint_url: str | None,
    access_key_id: str | None,
    secret_access_key: str | None,
    path_style: bool,
):
    """Create a boto3 S3 client.

    Args:
        region (str): AWS region
        endpoint_url (str | None): custom endpoint such as MinIO
        access_key_id (str | None): access key
        secret_access_key (str | None): secret key
        path_style (bool): use path-style addressing

    Returns:
        botocore.client.BaseClient: S3 client.
    """
    return boto3.client(
        "s3",
        region_name=region,
        endpoint_url=endpoint_url,
        aws_access_key_id=access_key_id,
        aws_secret_access_key=secret_access_key,
        # Most S3-compatible servers, such as MinIO, need path-style URLs.
        config=Config(s3={"addressing_style": "path" if path_style else "auto"}),
    )


def build_storage_options(
    region: str,
    endpoint_url: str | None,
    access_key_id: str | None,
    secret_access_key: str | None,
    allow_http: bool,
    path_style: bool,
) -> dict[str, str]:
    """Create the options Polars uses to read and write S3 objects.

    Args:
        region (str): AWS region
        endpoint_url (str | None): custom endpoint
        access_key_id (str | None): access key
        secret_access_key (str | None): secret key
        allow_http (bool): allow plain-HTTP endpoints
        path_style (bool): use path-style addressing

    Returns:
        dict[str, str]: options in the object_store format (aws_* keys).
    """
    options: dict[str, str] = {"aws_region": region}
    if endpoint_url:
        options["aws_endpoint_url"] = endpoint_url
    if access_key_id:
        options["aws_access_key_id"] = access_key_id
    if secret_access_key:
        options["aws_secret_access_key"] = secret_access_key
    if allow_http:
        options["aws_allow_http"] = "true"
    if path_style:
        # Path-style addressing is requested by turning virtual-hosted style off.
        options["aws_virtual_hosted_style_request"] = "false"
    return options
