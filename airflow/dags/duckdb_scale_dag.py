"""Map/reduce over an Iceberg table with one DuckDB pod per partition group.

The scheduler runs LocalExecutor, so the mapped KubernetesPodOperator tasks
start together (up to core.parallelism). Each pod reads its day slice through
DuckDB's iceberg extension. One reduce pod folds the Parquet partials.
"""

from __future__ import annotations

import sys
from datetime import datetime
from pathlib import Path

# The DAG bundle directory is on sys.path when Airflow parses this file. Tests
# and local imports use the same directory, which also holds planning.py.
_DAG_DIR = Path(__file__).resolve().parent
if str(_DAG_DIR) not in sys.path:
    sys.path.insert(0, str(_DAG_DIR))

import planning
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.sdk import DAG, Param, get_current_context, task
from kubernetes.client import models as k8s

WORKER_IMAGE = "duckdb-worker:local"
NAMESPACE = "airflow"
LAKE_CONFIG = "lake-config"

ENV_FROM = [
    k8s.V1EnvFromSource(config_map_ref=k8s.V1ConfigMapEnvSource(name=LAKE_CONFIG)),
]
CONTAINER_SECURITY = k8s.V1SecurityContext(
    run_as_non_root=True,
    run_as_user=1000,
    allow_privilege_escalation=False,
)
RESOURCES = k8s.V1ResourceRequirements(
    requests={
        "cpu": planning.POD_CPU_REQUEST,
        "memory": planning.POD_MEMORY_REQUEST,
    },
    limits={
        "cpu": planning.POD_CPU_LIMIT,
        "memory": planning.POD_MEMORY_LIMIT,
    },
)


def _pod(task_id: str, name: str, script: str, phase: str) -> dict:
    return {
        "task_id": task_id,
        "name": name,
        "namespace": NAMESPACE,
        "image": WORKER_IMAGE,
        "image_pull_policy": "IfNotPresent",
        "cmds": ["python", f"/opt/worker/{script}"],
        "env_from": ENV_FROM,
        "container_resources": RESOURCES,
        "container_security_context": CONTAINER_SECURITY,
        "in_cluster": True,
        "get_logs": True,
        "log_events_on_failure": True,
        "on_finish_action": "delete_pod",
        "do_xcom_push": False,
        "deferrable": False,
        "startup_timeout_seconds": 300,
        "random_name_suffix": True,
        "labels": {"app": "duckdb-worker", "demo": "duckdb-scale", "phase": phase},
    }


with DAG(
    dag_id="duckdb_scale",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=16,
    default_args={"retries": 0},
    params={
        "workers": Param(
            2,
            type="integer",
            minimum=1,
            maximum=planning.PARTITION_DAYS,
            description=(
                "How many DuckDB map pods to run. Each pod reads a contiguous "
                "slice of the day partitions."
            ),
        ),
        "query": Param(
            "light",
            type="string",
            enum=list(planning.QUERIES),
            description="light is one group-by. heavy joins vendors, percentiles, and a window.",
        ),
    },
    tags=["duckdb", "demo"],
    doc_md=(
        "Horizontal map/reduce with DuckDB on kind. "
        'Trigger with conf `{"workers": 1|2|4|8, "query": "light"|"heavy"}`.'
    ),
) as dag:

    @task
    def plan() -> dict:
        ctx = get_current_context()
        conf = dict(getattr(ctx["dag_run"], "conf", None) or {})
        raw = conf.get("workers", ctx["params"]["workers"])
        workers = int(raw)
        query = planning.normalize_query(str(conf.get("query", ctx["params"]["query"])))
        run_id = planning.sanitize_run_id(str(ctx["run_id"]))
        arguments = planning.map_arguments(workers, run_id, query=query)
        print(f"workers={workers} query={query} run_id={run_id} slices={len(arguments)}")
        for group in arguments:
            print("slice " + " ".join(group))
        return {
            "run_id": run_id,
            "workers": workers,
            "query": query,
            "arguments": arguments,
        }

    @task
    def map_arguments(plan_out: dict) -> list[list[str]]:
        return plan_out["arguments"]

    planned = plan()
    slices = map_arguments(planned)

    map_tasks = KubernetesPodOperator.partial(
        **_pod("map_aggregate", "duckdb-map", "map.py", "map"),
    ).expand(arguments=slices)

    reduce = KubernetesPodOperator(
        **_pod("reduce_aggregate", "duckdb-reduce", "reduce.py", "reduce"),
        arguments=[
            "--run-id",
            "{{ ti.xcom_pull(task_ids='plan', key='return_value')['run_id'] }}",
            "--workers",
            "{{ ti.xcom_pull(task_ids='plan', key='return_value')['workers'] }}",
            "--query",
            "{{ ti.xcom_pull(task_ids='plan', key='return_value')['query'] }}",
        ],
    )

    map_tasks >> reduce
