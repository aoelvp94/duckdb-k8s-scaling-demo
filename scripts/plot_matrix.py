"""Draw map-wall and DuckDB-compute medians from a benchmark CSV."""

from __future__ import annotations

import csv
from collections import defaultdict
from pathlib import Path


def write_chart(csv_path: Path, png_path: Path, title: str | None = None) -> None:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    points: dict[tuple[str, int, int], tuple[list[float], list[float]]] = defaultdict(
        lambda: ([], [])
    )
    with csv_path.open(newline="") as handle:
        for row in csv.DictReader(handle):
            if row.get("state") != "success" or row.get("compute_s") in {None, ""}:
                continue
            key = (row["query"], int(row["rows"]), int(row["workers"]))
            points[key][0].append(float(row["map_wall_s"]))
            points[key][1].append(float(row["compute_s"]))

    queries = sorted({key[0] for key in points})
    if not queries:
        raise SystemExit(f"no successful rows in {csv_path}")

    worker_ticks = sorted({key[2] for key in points})
    fig, axes = plt.subplots(len(queries), 2, figsize=(10, 3.4 * len(queries)), squeeze=False)
    for row_index, query in enumerate(queries):
        sizes = sorted({key[1] for key in points if key[0] == query})
        for size in sizes:
            workers = sorted(key[2] for key in points if key[0] == query and key[1] == size)
            walls = [_median(points[(query, size, worker)][0]) for worker in workers]
            computes = [_median(points[(query, size, worker)][1]) for worker in workers]
            label = f"{size / 1_000_000:g}M rows"
            axes[row_index][0].plot(workers, walls, marker="o", label=label)
            axes[row_index][1].plot(workers, computes, marker="o", label=label)
        axes[row_index][0].set_title(f"{query}: map wall (median)")
        axes[row_index][1].set_title(f"{query}: DuckDB compute (median of slowest pod)")
        for axis in axes[row_index]:
            axis.set_xlabel("workers")
            axis.set_ylabel("seconds")
            axis.set_xticks(worker_ticks)
            axis.grid(True, alpha=0.3)
            axis.legend(fontsize=8)
    if title:
        fig.suptitle(title, fontsize=9)
        fig.tight_layout(rect=(0, 0, 1, 0.97))
    else:
        fig.tight_layout()
    png_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(png_path, dpi=120)
    plt.close(fig)


def _median(values: list[float]) -> float:
    ordered = sorted(values)
    mid = len(ordered) // 2
    if len(ordered) % 2:
        return ordered[mid]
    return (ordered[mid - 1] + ordered[mid]) / 2.0


if __name__ == "__main__":
    import sys

    if len(sys.argv) != 3:
        raise SystemExit("usage: plot_matrix.py results.csv results.png")
    write_chart(Path(sys.argv[1]), Path(sys.argv[2]))
