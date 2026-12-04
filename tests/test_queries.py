from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "demo"))

import queries


class QueryTest(unittest.TestCase):
    def test_light_is_one_group_by(self) -> None:
        sql = queries.light_sql("lake.demo.trips", "DATE '2024-01-01'")
        self.assertIn("GROUP BY payment_type", sql)
        self.assertNotIn("JOIN", sql)
        self.assertIn("count(*)", sql)

    def test_heavy_joins_and_ranks(self) -> None:
        sql = queries.heavy_sql("lake.demo.trips", "lake.demo.vendors", "DATE '2024-01-01'")
        self.assertIn("JOIN lake.demo.vendors", sql)
        self.assertIn("quantile_cont(fare_amount, 0.5)", sql)
        self.assertIn("quantile_cont(fare_amount, 0.95)", sql)
        self.assertIn("row_number() OVER", sql)
        self.assertIn("GROUP BY vendor_id, vendor_name, payment_type, trip_date", sql)
        self.assertIn("GROUP BY vendor_id, payment_type, date_trunc('hour', pickup_at)", sql)
        self.assertIn("sum(fare_amount)", sql)


if __name__ == "__main__":
    unittest.main()
