"""Combine partial Parquet aggregates and commit a small Iceberg summary."""

from __future__ import annotations

import argparse
import json
import time

import pyarrow as pa
from duckdb_session import connect
from lake import ensure_namespace, rest_catalog, s3_client
from planning import sanitize_run_id
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.io.pyarrow import schema_to_pyarrow
from pyiceberg.schema import Schema
from pyiceberg.types import DoubleType, IntegerType, LongType, NestedField
from settings import Settings

SUMMARY_SCHEMA = Schema(
    NestedField(1, "payment_type", IntegerType(), required=True),
    NestedField(2, "trips", LongType(), required=True),
    NestedField(3, "fare_sum", DoubleType(), required=True),
    NestedField(4, "tip_sum", DoubleType(), required=True),
    NestedField(5, "distance_sum", DoubleType(), required=True),
    NestedField(6, "total_sum", DoubleType(), required=True),
)


def _summary_identifier(settings: Settings) -> str:
    return f"{settings.iceberg_namespace}.trip_summary"


def _write_summary(settings: Settings, table: pa.Table) -> str:
    catalog = rest_catalog(settings)
    ensure_namespace(catalog, settings)
    identifier = _summary_identifier(settings)
    try:
        iceberg = catalog.load_table(identifier)
    except NoSuchTableError:
        iceberg = catalog.create_table(
            identifier,
            schema=SUMMARY_SCHEMA,
            location=(f"s3://{settings.s3_bucket}/{settings.iceberg_namespace}/trip_summary"),
        )
    aligned = table.cast(schema_to_pyarrow(iceberg.schema()))
    iceberg.overwrite(aligned)
    return identifier


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--workers", required=False)
    parser.add_argument("--query", default="light")
    args = parser.parse_args()
    settings = Settings.from_env()
    run_id = sanitize_run_id(args.run_id)
    partials = f"s3://{settings.s3_bucket}/partials/{run_id}/worker-*.parquet"
    destination = f"s3://{settings.s3_bucket}/results/{run_id}/summary.parquet"
    started = time.perf_counter()
    con = connect(settings)
    aggregate = f"""
        SELECT
            payment_type::INTEGER AS payment_type,
            sum(trips)::BIGINT AS trips,
            sum(fare_sum)::DOUBLE AS fare_sum,
            sum(tip_sum)::DOUBLE AS tip_sum,
            sum(distance_sum)::DOUBLE AS distance_sum,
            sum(total_sum)::DOUBLE AS total_sum
        FROM read_parquet('{partials}', union_by_name => true)
        GROUP BY payment_type
        ORDER BY payment_type
    """
    arrow = con.sql(aggregate).to_arrow_table()
    con.register("summary_arrow", arrow)
    copy_sql = (
        f"COPY (SELECT * FROM summary_arrow) TO '{destination}' "
        "(FORMAT PARQUET, OVERWRITE_OR_IGNORE)"
    )
    con.execute(copy_sql)
    identifier = _write_summary(settings, arrow)
    total_trips = int(pa.compute.sum(arrow.column("trips")).as_py() or 0)
    meta_key = f"{settings.iceberg_namespace}/_meta.json"
    expected = None
    try:
        body = (
            s3_client(settings).get_object(Bucket=settings.s3_bucket, Key=meta_key)["Body"].read()
        )
        expected = int(json.loads(body)["rows"])
    except Exception as exc:
        print(f"could not read {meta_key}: {exc}")
    match = expected is not None and expected == total_trips
    payload = {
        "run_id": run_id,
        "query": args.query,
        "workers_arg": args.workers,
        "partials": partials,
        "destination": destination,
        "iceberg_table": identifier,
        "trips": total_trips,
        "expected_trips": expected,
        "checksum_ok": match,
        "groups": arrow.num_rows,
        "elapsed_seconds": round(time.perf_counter() - started, 3),
    }
    print(arrow.to_pylist())
    print("REDUCE_RESULT " + json.dumps(payload, sort_keys=True))
    if expected is not None and not match:
        raise SystemExit(
            f"checksum failed: aggregated {total_trips} trips, generator wrote {expected}"
        )


if __name__ == "__main__":
    main()
