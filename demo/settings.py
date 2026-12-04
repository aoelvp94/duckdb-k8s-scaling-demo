"""Runtime settings shared by the generator and the DuckDB pods."""

from __future__ import annotations

import os
from dataclasses import dataclass


def _required(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise SystemExit(f"missing environment variable {name}")
    return value


@dataclass(frozen=True)
class Settings:
    s3_endpoint: str
    s3_access_key: str
    s3_secret_key: str
    s3_bucket: str
    s3_region: str
    iceberg_rest_uri: str
    iceberg_warehouse: str
    iceberg_namespace: str
    iceberg_table: str

    @classmethod
    def from_env(cls) -> Settings:
        return cls(
            s3_endpoint=_required("S3_ENDPOINT"),
            s3_access_key=_required("S3_ACCESS_KEY"),
            s3_secret_key=_required("S3_SECRET_KEY"),
            s3_bucket=_required("S3_BUCKET"),
            s3_region=os.environ.get("S3_REGION", "us-east-1").strip() or "us-east-1",
            iceberg_rest_uri=_required("ICEBERG_REST_URI"),
            iceberg_warehouse=_required("ICEBERG_WAREHOUSE"),
            iceberg_namespace=_required("ICEBERG_NAMESPACE"),
            iceberg_table=_required("ICEBERG_TABLE"),
        )

    def duckdb_s3_endpoint(self) -> str:
        """DuckDB's S3 secret wants host:port, without a scheme."""
        endpoint = self.s3_endpoint
        for prefix in ("https://", "http://"):
            if endpoint.startswith(prefix):
                endpoint = endpoint[len(prefix) :]
        return endpoint.rstrip("/")
