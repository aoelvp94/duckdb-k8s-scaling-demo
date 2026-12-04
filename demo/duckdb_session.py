"""Open a DuckDB connection that can read the demo Iceberg REST catalog and MinIO."""

from __future__ import annotations

import time

import duckdb
from settings import Settings


def _load_extension(con: duckdb.DuckDBPyConnection, name: str) -> None:
    """Load an extension baked into the image. INSTALL only if that copy is missing."""
    con.execute("SET autoinstall_known_extensions = false")
    con.execute("SET autoload_known_extensions = false")
    try:
        con.execute(f"LOAD {name}")
    except duckdb.Error:
        con.execute(f"INSTALL {name}")
        con.execute(f"LOAD {name}")


def connect(settings: Settings, attempts: int = 8) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    _load_extension(con, "iceberg")
    _load_extension(con, "httpfs")
    endpoint = settings.duckdb_s3_endpoint().replace("'", "")
    key = settings.s3_access_key.replace("'", "")
    secret = settings.s3_secret_key.replace("'", "")
    region = settings.s3_region.replace("'", "")
    rest = settings.iceberg_rest_uri.replace("'", "")
    namespace = settings.iceberg_namespace.replace("'", "")
    con.execute(
        f"""
        CREATE OR REPLACE SECRET minio (
            TYPE s3,
            KEY_ID '{key}',
            SECRET '{secret}',
            ENDPOINT '{endpoint}',
            URL_STYLE 'path',
            USE_SSL false,
            REGION '{region}'
        )
        """
    )
    attach = f"""
        ATTACH 'warehouse' AS lake (
            TYPE iceberg,
            URI '{rest}',
            AUTHORIZATION_TYPE 'NONE',
            ACCESS_DELEGATION_MODE 'none',
            DEFAULT_SCHEMA '{namespace}'
        )
    """
    last_error: Exception | None = None
    for attempt in range(1, attempts + 1):
        try:
            con.execute(attach)
            return con
        except Exception as exc:
            last_error = exc
            print(f"waiting for iceberg catalog ({attempt}/{attempts}): {exc}")
            time.sleep(3)
    raise SystemExit(f"could not attach the Iceberg REST catalog: {last_error}")
