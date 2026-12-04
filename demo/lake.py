"""MinIO bucket helper and a PyIceberg REST catalog client."""

from __future__ import annotations

import time

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError
from pyiceberg.catalog import load_catalog
from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.exceptions import NamespaceAlreadyExistsError, NoSuchNamespaceError, NoSuchTableError
from settings import Settings


def s3_client(settings: Settings):
    return boto3.client(
        "s3",
        endpoint_url=settings.s3_endpoint,
        aws_access_key_id=settings.s3_access_key,
        aws_secret_access_key=settings.s3_secret_key,
        region_name=settings.s3_region,
        config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 5}),
    )


def ensure_bucket(settings: Settings, attempts: int = 30) -> None:
    client = s3_client(settings)
    last_error: Exception | None = None
    for attempt in range(1, attempts + 1):
        try:
            client.head_bucket(Bucket=settings.s3_bucket)
            print(f"bucket {settings.s3_bucket} exists")
            return
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code not in {"404", "NoSuchBucket", "403"}:
                last_error = exc
        except Exception as exc:  # MinIO may still be starting
            last_error = exc
        try:
            if settings.s3_region == "us-east-1":
                client.create_bucket(Bucket=settings.s3_bucket)
            else:
                client.create_bucket(
                    Bucket=settings.s3_bucket,
                    CreateBucketConfiguration={"LocationConstraint": settings.s3_region},
                )
            print(f"created bucket {settings.s3_bucket}")
            return
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code in {"BucketAlreadyOwnedByYou", "BucketAlreadyExists"}:
                print(f"bucket {settings.s3_bucket} exists")
                return
            last_error = exc
        print(f"waiting for bucket {settings.s3_bucket} ({attempt}/{attempts}): {last_error}")
        time.sleep(2)
    raise SystemExit(f"could not create bucket {settings.s3_bucket}: {last_error}")


def rest_catalog(settings: Settings) -> RestCatalog:
    catalog = load_catalog(
        settings.iceberg_warehouse,
        **{
            "type": "rest",
            "uri": settings.iceberg_rest_uri,
            "warehouse": settings.iceberg_warehouse,
            "s3.endpoint": settings.s3_endpoint,
            "s3.access-key-id": settings.s3_access_key,
            "s3.secret-access-key": settings.s3_secret_key,
            "s3.path-style-access": "true",
            "s3.region": settings.s3_region,
        },
    )
    if not isinstance(catalog, RestCatalog):
        raise SystemExit(f"expected a REST catalog, got {type(catalog).__name__}")
    return catalog


def ensure_namespace(catalog: RestCatalog, settings: Settings) -> None:
    properties = {"location": f"s3://{settings.s3_bucket}/{settings.iceberg_namespace}"}
    try:
        catalog.create_namespace(settings.iceberg_namespace, properties)
        print(f"created namespace {settings.iceberg_namespace}")
    except NamespaceAlreadyExistsError:
        print(f"namespace {settings.iceberg_namespace} exists")


def drop_table_if_present(catalog: RestCatalog, identifier: str) -> None:
    try:
        catalog.drop_table(identifier)
        print(f"dropped table {identifier}")
    except (NoSuchTableError, NoSuchNamespaceError):
        return
