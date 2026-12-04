"""Read one slice of the Iceberg trip table and write a partial aggregate."""

from __future__ import annotations

import argparse
import json
import time
from datetime import date

from duckdb_session import connect
from planning import sanitize_run_id
from settings import Settings


def _dates(raw: str) -> list[str]:
    values = [part.strip() for part in raw.split(",") if part.strip()]
    if not values:
        raise SystemExit("--dates is empty")
    for value in values:
        date.fromisoformat(value)
    return values


def _sql_date_list(dates: list[str]) -> str:
    return ", ".join(f"DATE '{value}'" for value in dates)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--worker-id", type=int, required=True)
    parser.add_argument("--workers", type=int, required=True)
    parser.add_argument("--dates", required=True)
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args()
    if args.worker_id < 0 or args.workers < 1:
        raise SystemExit("worker-id and workers must be non-negative, workers >= 1")

    settings = Settings.from_env()
    dates = _dates(args.dates)
    run_id = sanitize_run_id(args.run_id)
    destination = f"s3://{settings.s3_bucket}/partials/{run_id}/worker-{args.worker_id}.parquet"
    where = _sql_date_list(dates)
    started = time.perf_counter()
    con = connect(settings)
    aggregate = f"""
        SELECT
            payment_type::INTEGER AS payment_type,
            count(*)::BIGINT AS trips,
            sum(fare_amount)::DOUBLE AS fare_sum,
            sum(tip_amount)::DOUBLE AS tip_sum,
            sum(trip_distance)::DOUBLE AS distance_sum,
            sum(total_amount)::DOUBLE AS total_sum
        FROM lake.{settings.iceberg_namespace}.{settings.iceberg_table}
        WHERE trip_date IN ({where})
        GROUP BY payment_type
        ORDER BY payment_type
    """
    query_started = time.perf_counter()
    con.execute(f"COPY ({aggregate}) TO '{destination}' (FORMAT PARQUET, OVERWRITE_OR_IGNORE)")
    query_seconds = time.perf_counter() - query_started
    row = con.execute(
        f"""
        SELECT coalesce(sum(trips), 0)::BIGINT
        FROM read_parquet('{destination}')
        """
    ).fetchone()
    trips = int(row[0]) if row else 0
    payload = {
        "worker_id": args.worker_id,
        "workers": args.workers,
        "dates": dates,
        "run_id": run_id,
        "trips": trips,
        "destination": destination,
        "query_seconds": round(query_seconds, 3),
        "elapsed_seconds": round(time.perf_counter() - started, 3),
    }
    print("MAP_RESULT " + json.dumps(payload, sort_keys=True))


if __name__ == "__main__":
    main()
