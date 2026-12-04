"""Median and min/max helpers for the benchmark matrix. No Airflow imports."""

from __future__ import annotations


def median(values: list[float]) -> float:
    if not values:
        raise ValueError("median of an empty list")
    ordered = sorted(values)
    mid = len(ordered) // 2
    if len(ordered) % 2:
        return float(ordered[mid])
    return (float(ordered[mid - 1]) + float(ordered[mid])) / 2.0


def span(values: list[float]) -> dict[str, float]:
    if not values:
        raise ValueError("span of an empty list")
    return {"median": median(values), "min": float(min(values)), "max": float(max(values))}


def startup_seconds(map_wall: float, compute: float) -> float:
    """Map-phase wall clock that is not the slowest pod's DuckDB statement."""
    return max(0.0, map_wall - compute)
