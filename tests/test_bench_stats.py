from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import bench_stats


class BenchStatsTest(unittest.TestCase):
    def test_median_odd_and_even(self) -> None:
        self.assertEqual(bench_stats.median([5, 1, 3]), 3)
        self.assertEqual(bench_stats.median([1, 2, 3, 4]), 2.5)

    def test_span(self) -> None:
        stats = bench_stats.span([4.0, 1.0, 3.0])
        self.assertEqual(stats, {"median": 3.0, "min": 1.0, "max": 4.0})

    def test_startup_does_not_go_negative(self) -> None:
        self.assertEqual(bench_stats.startup_seconds(10.0, 4.0), 6.0)
        self.assertEqual(bench_stats.startup_seconds(4.0, 4.2), 0.0)


if __name__ == "__main__":
    unittest.main()
