from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "airflow" / "dags"))

import planning


class PlanningTest(unittest.TestCase):
    def test_eight_days_from_new_year(self) -> None:
        dates = planning.partition_dates()
        self.assertEqual(len(dates), 8)
        self.assertEqual(dates[0], "2024-01-01")
        self.assertEqual(dates[-1], "2024-01-08")

    def test_split_covers_every_day_once(self) -> None:
        dates = planning.partition_dates()
        for workers in (1, 2, 4, 8):
            groups = planning.split_dates(dates, workers)
            self.assertEqual(len(groups), workers)
            flat = [day for group in groups for day in group]
            self.assertEqual(flat, dates)
            self.assertTrue(all(group for group in groups))

    def test_uneven_split(self) -> None:
        groups = planning.split_dates(["a", "b", "c", "d", "e"], 2)
        self.assertEqual(groups, [["a", "b", "c"], ["d", "e"]])

    def test_rejects_too_many_workers(self) -> None:
        with self.assertRaises(ValueError):
            planning.split_dates(planning.partition_dates(), 9)

    def test_map_arguments_are_cli_safe(self) -> None:
        args = planning.map_arguments(4, "manual__2026-12-04T07:20:00+00:00")
        self.assertEqual(len(args), 4)
        for worker_id, group in enumerate(args):
            self.assertEqual(group[0], "--worker-id")
            self.assertEqual(group[1], str(worker_id))
            self.assertNotIn(":", group[-1])
            self.assertNotIn("+", group[-1])

    def test_sanitize_collapses_empty(self) -> None:
        self.assertEqual(planning.sanitize_run_id("///"), "run")


if __name__ == "__main__":
    unittest.main()
