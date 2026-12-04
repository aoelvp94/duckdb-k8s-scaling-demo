"""Write a synthetic trip table to Iceberg, partitioned by day.

DuckDB 2.0.1 can write Iceberg through a REST catalog, but the Apache
iceberg-rest-fixture is the catalog PyIceberg 0.12 is tested against. The
multi-million-row load therefore uses PyIceberg. The map pods read that table
back with DuckDB.
"""

from __future__ import annotations

import json
import os
from datetime import date, datetime, time

import numpy as np
import pyarrow as pa
from lake import drop_table_if_present, ensure_bucket, ensure_namespace, rest_catalog, s3_client
from planning import DEFAULT_ROWS, partition_dates
from pyiceberg.io.pyarrow import schema_to_pyarrow
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import (
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    NestedField,
    StringType,
    TimestampType,
)
from settings import Settings

# Fewer Iceberg commits than one file per 100k rows. 100M rows is 200 commits.
CHUNK_ROWS = 500_000
VENDORS = (
    (1, "Creative Mobile", 1),
    (2, "VeriFone", 1),
    (3, "CMT", 2),
    (4, "DDS", 2),
    (5, "Curb", 1),
    (6, "Other", 2),
)


def vendor_schema() -> Schema:
    return Schema(
        NestedField(1, "vendor_id", IntegerType(), required=True),
        NestedField(2, "vendor_name", StringType(), required=True),
        NestedField(3, "rate_class", IntegerType(), required=True),
    )


def trip_schema() -> Schema:
    return Schema(
        NestedField(1, "trip_id", LongType(), required=True),
        NestedField(2, "vendor_id", IntegerType(), required=True),
        NestedField(3, "pickup_at", TimestampType(), required=True),
        NestedField(4, "passenger_count", IntegerType(), required=True),
        NestedField(5, "trip_distance", DoubleType(), required=True),
        NestedField(6, "fare_amount", DoubleType(), required=True),
        NestedField(7, "tip_amount", DoubleType(), required=True),
        NestedField(8, "total_amount", DoubleType(), required=True),
        NestedField(9, "payment_type", IntegerType(), required=True),
        NestedField(10, "trip_date", DateType(), required=True),
    )


def _day_start_us(day: date) -> int:
    midnight = datetime.combine(day, time.min)
    return int(midnight.timestamp() * 1_000_000)


def _chunk_table(
    arrow_schema: pa.Schema,
    *,
    day: date,
    start_id: int,
    offset: int,
    count: int,
    rng: np.random.Generator,
) -> pa.Table:
    payment = rng.integers(1, 7, size=count, dtype=np.int32)
    fare = rng.uniform(3.0, 80.0, size=count)
    # Payment type 1 is card, matching the TLC encoding. Cash trips have no tip.
    tip = np.where(payment == 1, fare * rng.uniform(0.0, 0.30, size=count), 0.0)
    distance = rng.uniform(0.2, 30.0, size=count)
    pickup = _day_start_us(day) + rng.integers(0, 24 * 3600 * 1_000_000, size=count)
    raw = pa.table(
        {
            "trip_id": np.arange(start_id + offset, start_id + offset + count, dtype=np.int64),
            "vendor_id": rng.integers(1, len(VENDORS) + 1, size=count, dtype=np.int32),
            "pickup_at": pa.array(pickup, type=pa.timestamp("us")),
            "passenger_count": rng.integers(1, 7, size=count, dtype=np.int32),
            "trip_distance": fare * 0 + distance,
            "fare_amount": fare,
            "tip_amount": tip,
            "total_amount": fare + tip + 1.5,
            "payment_type": payment,
            "trip_date": np.full(count, (day - date(1970, 1, 1)).days, dtype=np.int32),
        }
    )
    return raw.cast(arrow_schema)


def _write_vendors(catalog, settings: Settings) -> None:
    identifier = f"{settings.iceberg_namespace}.vendors"
    drop_table_if_present(catalog, identifier)
    table = catalog.create_table(
        identifier,
        schema=vendor_schema(),
        location=f"s3://{settings.s3_bucket}/{settings.iceberg_namespace}/vendors",
        properties={"write.format.default": "parquet"},
    )
    arrow_schema = schema_to_pyarrow(table.schema())
    names = [name for _vendor_id, name, _rate in VENDORS]
    batch = pa.table(
        {
            "vendor_id": pa.array(
                [vendor_id for vendor_id, _name, _rate in VENDORS],
                type=pa.int32(),
            ),
            "vendor_name": pa.array(names, type=pa.string()),
            "rate_class": pa.array([rate for _vendor_id, _name, rate in VENDORS], type=pa.int32()),
        }
    ).cast(arrow_schema)
    table.append(batch)
    print(f"created {identifier} rows={len(VENDORS)}")


def main() -> None:
    settings = Settings.from_env()
    total_rows = int(os.environ.get("DEMO_ROWS", str(DEFAULT_ROWS)))
    dates = partition_dates()
    if total_rows < len(dates):
        raise SystemExit(
            f"DEMO_ROWS ({total_rows}) must be at least the partition count ({len(dates)})"
        )

    ensure_bucket(settings)
    catalog = rest_catalog(settings)
    ensure_namespace(catalog, settings)
    _write_vendors(catalog, settings)
    identifier = f"{settings.iceberg_namespace}.{settings.iceberg_table}"
    drop_table_if_present(catalog, identifier)
    table = catalog.create_table(
        identifier,
        schema=trip_schema(),
        partition_spec=PartitionSpec(
            PartitionField(
                source_id=10,
                field_id=1000,
                transform=IdentityTransform(),
                name="trip_date",
            )
        ),
        location=f"s3://{settings.s3_bucket}/{settings.iceberg_namespace}/{settings.iceberg_table}",
        properties={"write.format.default": "parquet"},
    )
    arrow_schema = schema_to_pyarrow(table.schema())
    print(f"created {identifier} partitioned by trip_date; arrow schema={arrow_schema}")

    per_day, remainder = divmod(total_rows, len(dates))
    next_id = 1
    written = 0
    for index, iso_day in enumerate(dates):
        day = date.fromisoformat(iso_day)
        day_rows = per_day + (1 if index < remainder else 0)
        rng = np.random.default_rng(20240101 + index)
        produced = 0
        while produced < day_rows:
            count = min(CHUNK_ROWS, day_rows - produced)
            batch = _chunk_table(
                arrow_schema,
                day=day,
                start_id=next_id,
                offset=produced,
                count=count,
                rng=rng,
            )
            table.append(batch)
            produced += count
            written += count
        next_id += day_rows
        print(f"appended {day_rows} rows for {iso_day} (running total {written})")

    meta = {
        "rows": written,
        "days": dates,
        "partitions": len(dates),
        "namespace": settings.iceberg_namespace,
        "table": settings.iceberg_table,
        "vendors": len(VENDORS),
    }
    s3_client(settings).put_object(
        Bucket=settings.s3_bucket,
        Key=f"{settings.iceberg_namespace}/_meta.json",
        Body=json.dumps(meta).encode(),
        ContentType="application/json",
    )
    print(f"GENERATED rows={written} days={len(dates)} table={identifier}")


if __name__ == "__main__":
    main()
