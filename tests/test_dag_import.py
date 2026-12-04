from __future__ import annotations

import os
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DAG_DIR = ROOT / "airflow" / "dags"
os.environ.setdefault("AIRFLOW_HOME", "/tmp/airflow-home-test")
os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "false")
os.environ.setdefault("AIRFLOW__CORE__UNIT_TEST_MODE", "true")
os.environ.setdefault("AIRFLOW__CORE__EXECUTOR", "LocalExecutor")
os.environ.setdefault(
    "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", "sqlite:////tmp/airflow-home-test/airflow.db"
)
Path("/tmp/airflow-home-test").mkdir(parents=True, exist_ok=True)
sys.path.insert(0, str(DAG_DIR))


class DagImportTest(unittest.TestCase):
    def test_duckdb_scale_imports(self) -> None:
        import importlib.util

        spec = importlib.util.spec_from_file_location(
            "duckdb_scale_dag",
            DAG_DIR / "duckdb_scale_dag.py",
        )
        self.assertIsNotNone(spec)
        assert spec is not None and spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        dag = module.dag
        self.assertEqual(dag.dag_id, "duckdb_scale")
        task_ids = {task.task_id for task in dag.tasks}
        self.assertEqual(
            task_ids,
            {"plan", "map_arguments", "map_aggregate", "reduce_aggregate"},
        )
        reduce = dag.get_task("reduce_aggregate")
        upstream = {task.task_id for task in reduce.upstream_list}
        self.assertIn("map_aggregate", upstream)
        self.assertEqual(reduce.on_finish_action, "delete_pod")
        self.assertFalse(reduce.deferrable)
        self.assertTrue(reduce.in_cluster)
        self.assertEqual(reduce.image, "duckdb-worker:local")
        self.assertEqual(reduce.container_resources.requests["cpu"], "250m")
        self.assertEqual(reduce.container_resources.requests["memory"], "1Gi")
        self.assertEqual(reduce.container_resources.limits["cpu"], "1")
        self.assertEqual(reduce.container_resources.limits["memory"], "3Gi")
        self.assertIn("query", dag.params)


if __name__ == "__main__":
    unittest.main()
