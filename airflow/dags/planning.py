"""Pure functions shared by the DAG and the worker image.

The date list is the contract between the generator and the map pods. Change
PARTITION_DAYS here, rebuild the worker image, and re-apply the DAG.
"""

from __future__ import annotations

from datetime import date, timedelta

START = date(2024, 1, 1)
# 32 day partitions divide evenly across 1, 2, 4, 8, 16, and 32 workers.
PARTITION_DAYS = 32
DEFAULT_ROWS = 4_000_000
QUERIES = ("light", "heavy")
# Explicit pod budget. The 1 CPU limit means four pods can each take one core
# of a 4-vCPU machine. Eight pods still schedule (request is 250m) but share
# those four cores. Memory request is what the scheduler reserves; the limit
# is the ceiling for one DuckDB process.
POD_CPU_REQUEST = "250m"
POD_CPU_LIMIT = "1"
POD_MEMORY_REQUEST = "1Gi"
POD_MEMORY_LIMIT = "3Gi"


def partition_dates(days: int = PARTITION_DAYS, start: date = START) -> list[str]:
    if days < 1:
        raise ValueError("days must be >= 1")
    return [(start + timedelta(days=i)).isoformat() for i in range(days)]


def split_dates(dates: list[str], workers: int) -> list[list[str]]:
    """Split ordered partition dates into ``workers`` contiguous groups."""
    if workers < 1:
        raise ValueError("workers must be >= 1")
    if workers > len(dates):
        raise ValueError(
            f"workers ({workers}) cannot exceed partitions ({len(dates)}). "
            "Each map pod needs at least one day."
        )
    base, extra = divmod(len(dates), workers)
    groups: list[list[str]] = []
    index = 0
    for worker in range(workers):
        take = base + (1 if worker < extra else 0)
        groups.append(dates[index : index + take])
        index += take
    return groups


def sanitize_run_id(run_id: str) -> str:
    """Make an Airflow run id safe as a single S3 path segment."""
    cleaned = []
    for char in run_id:
        if char.isalnum() or char in "-_.":
            cleaned.append(char)
        else:
            cleaned.append("-")
    safe = "".join(cleaned).strip("-.")
    return (safe or "run")[:80]


def normalize_query(query: str) -> str:
    name = query.strip().lower()
    if name not in QUERIES:
        raise ValueError(f"query must be one of {', '.join(QUERIES)}")
    return name


def map_arguments(
    workers: int,
    run_id: str,
    dates: list[str] | None = None,
    query: str = "light",
) -> list[list[str]]:
    """CLI args for each mapped KubernetesPodOperator task."""
    chosen = partition_dates() if dates is None else list(dates)
    safe_run = sanitize_run_id(run_id)
    safe_query = normalize_query(query)
    arguments: list[list[str]] = []
    for worker_id, group in enumerate(split_dates(chosen, workers)):
        arguments.append(
            [
                "--worker-id",
                str(worker_id),
                "--workers",
                str(workers),
                "--dates",
                ",".join(group),
                "--run-id",
                safe_run,
                "--query",
                safe_query,
            ]
        )
    return arguments
