from __future__ import annotations

import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def _read(relative: str) -> str:
    return (ROOT / relative).read_text()


class WiringTest(unittest.TestCase):
    def test_service_dns_is_shared(self) -> None:
        endpoint = "minio.lakehouse.svc.cluster.local:9000"
        catalog = "iceberg-rest.lakehouse.svc.cluster.local:8181"
        for relative in (
            "k8s/lakehouse.yaml",
            "k8s/airflow.yaml",
            "airflow/dags/duckdb_scale_dag.py",
        ):
            text = _read(relative)
            if relative.endswith(".py"):
                self.assertIn("lake-config", text)
            else:
                self.assertIn(endpoint, text)
                self.assertIn(catalog, text)

    def test_versions_are_referenced(self) -> None:
        repo = "\n".join(
            path.read_text(errors="replace")
            for path in ROOT.rglob("*")
            if path.is_file()
            and ".git" not in path.parts
            and path.name != "versions.env"
            and "__pycache__" not in path.parts
        )
        for line in _read("versions.env").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            _key, value = line.split("=", 1)
            self.assertIn(value, repo, msg=f"{_key}={value} is not referenced outside versions.env")


if __name__ == "__main__":
    unittest.main()
