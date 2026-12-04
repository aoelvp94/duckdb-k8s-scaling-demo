#!/usr/bin/env python3
"""Trigger duckdb_scale and print the map-phase wall clock and the total."""

from __future__ import annotations

import argparse
import json
import os
import platform
import sys
import time
import urllib.error
import urllib.request
from datetime import UTC, datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "airflow" / "dags"))

import planning  # noqa: E402

DAG_ID = "duckdb_scale"
TERMINAL = {"success", "failed"}


def _request(method: str, url: str, payload: dict | None = None, token: str | None = None):
    data = None if payload is None else json.dumps(payload).encode()
    headers = {"Accept": "application/json"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    if token:
        headers["Authorization"] = f"Bearer {token}"
    request = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            body = response.read().decode()
            return response.status, json.loads(body) if body else {}
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode(errors="replace")
        try:
            parsed = json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            parsed = {"raw": raw}
        return exc.code, parsed


class Airflow:
    def __init__(self, base_url: str) -> None:
        self.base_url = base_url.rstrip("/")
        self.token: str | None = None

    def _url(self, path: str) -> str:
        return self.base_url + path

    def call(self, method: str, path: str, payload: dict | None = None):
        status, body = _request(method, self._url(path), payload, self.token)
        if status in {401, 403} and self.token is None:
            self.token = self._login()
            status, body = _request(method, self._url(path), payload, self.token)
        return status, body

    def _login(self) -> str:
        status, body = _request("GET", self._url("/auth/token"))
        if status == 201 and isinstance(body, dict) and body.get("access_token"):
            return str(body["access_token"])
        status, body = _request(
            "POST",
            self._url("/auth/token"),
            {"username": "admin", "password": "admin"},
        )
        if status == 201 and isinstance(body, dict) and body.get("access_token"):
            return str(body["access_token"])
        raise SystemExit(f"could not authenticate to Airflow ({status}): {body}")

    def wait_until_healthy(self, timeout: int) -> None:
        deadline = time.monotonic() + timeout
        last: object = None
        while time.monotonic() < deadline:
            try:
                status, body = self.call("GET", "/api/v2/monitor/health")
            except urllib.error.URLError as exc:
                status, body = 0, str(exc.reason)
            last = body
            if status == 200:
                return
            time.sleep(3)
        raise SystemExit(f"Airflow API was not healthy at {self.base_url}: {last}")

    def unpause(self) -> None:
        deadline = time.monotonic() + 180
        last: object = None
        while time.monotonic() < deadline:
            status, body = self.call("PATCH", f"/api/v2/dags/{DAG_ID}", {"is_paused": False})
            last = body
            if status == 200:
                return
            if status == 404:
                time.sleep(3)
                continue
            raise SystemExit(f"could not unpause {DAG_ID} ({status}): {body}")
        raise SystemExit(f"DAG {DAG_ID} was not parsed within 180s: {last}")

    def trigger(self, workers: int) -> str:
        stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%f")
        run_id = f"scale-w{workers}-{stamp}"
        logical = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        payload = {
            "dag_run_id": run_id,
            "logical_date": logical,
            "conf": {"workers": workers},
        }
        status, body = self.call("POST", f"/api/v2/dags/{DAG_ID}/dagRuns", payload)
        if status not in {200, 201}:
            raise SystemExit(f"could not trigger {DAG_ID} ({status}): {body}")
        return str(body.get("dag_run_id") or run_id)

    def wait_run(self, run_id: str, timeout: int) -> dict:
        deadline = time.monotonic() + timeout
        path = f"/api/v2/dags/{DAG_ID}/dagRuns/{run_id}"
        last: dict = {}
        while time.monotonic() < deadline:
            status, body = self.call("GET", path)
            if status != 200 or not isinstance(body, dict):
                print(f"waiting for dag run {run_id} ({status})", flush=True)
                time.sleep(5)
                continue
            last = body
            state = str(body.get("state"))
            print(f"dag_run {run_id} state={state}", flush=True)
            if state in TERMINAL:
                return body
            time.sleep(5)
        raise SystemExit(f"timed out waiting for {run_id}: {last}")

    def task_instances(self, run_id: str) -> list[dict]:
        status, body = self.call(
            "GET",
            f"/api/v2/dags/{DAG_ID}/dagRuns/{run_id}/taskInstances?limit=100",
        )
        if status != 200 or not isinstance(body, dict):
            raise SystemExit(f"could not list task instances ({status}): {body}")
        tasks = body.get("task_instances")
        if not isinstance(tasks, list):
            raise SystemExit(f"unexpected task instance payload: {body}")
        return [task for task in tasks if isinstance(task, dict)]

    def print_reduce_log(self, run_id: str) -> None:
        status, body = self.call(
            "GET",
            f"/api/v2/dags/{DAG_ID}/dagRuns/{run_id}/taskInstances/reduce_aggregate/logs/1"
            "?full_content=true&map_index=-1",
        )
        events: list[str] = []
        if isinstance(body, dict):
            content = body.get("content")
            if isinstance(content, list):
                events = [
                    str(item.get("event"))
                    for item in content
                    if isinstance(item, dict) and item.get("event") is not None
                ]
        if not events:
            events = (body if isinstance(body, str) else json.dumps(body)).splitlines()
        interesting = [
            line
            for line in events
            if "REDUCE_RESULT" in line or "checksum failed" in line or "MAP_RESULT" in line
        ]
        if interesting:
            print("--- reduce log ---")
            for line in interesting[-20:]:
                marker = "REDUCE_RESULT"
                if marker in line:
                    line = line[line.index(marker) :]
                print(line.rstrip())
        elif status != 200:
            print(f"(reduce log not available yet: HTTP {status})")


def _parse_time(value: object) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    text = value.replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed


def _seconds(start: datetime, end: datetime) -> float:
    return max(0.0, (end - start).total_seconds())


def summarize(tasks: list[dict]) -> dict:
    maps = [
        task
        for task in tasks
        if task.get("task_id") == "map_aggregate" and int(task.get("map_index") or 0) >= 0
    ]
    reduces = [task for task in tasks if task.get("task_id") == "reduce_aggregate"]
    map_starts = [stamp for task in maps if (stamp := _parse_time(task.get("start_date")))]
    map_ends = [stamp for task in maps if (stamp := _parse_time(task.get("end_date")))]
    reduce_ends = [stamp for task in reduces if (stamp := _parse_time(task.get("end_date")))]
    if not map_starts or not map_ends or not reduce_ends:
        raise SystemExit(f"task instances are missing timestamps: {tasks}")
    map_wall = _seconds(min(map_starts), max(map_ends))
    total = _seconds(min(map_starts), max(reduce_ends))
    states = {
        f"{task.get('task_id')}[{task.get('map_index')}]": task.get("state") for task in tasks
    }
    failed = [name for name, state in states.items() if state not in {None, "success", "skipped"}]
    return {
        "map_wall_s": map_wall,
        "total_s": total,
        "map_tasks": len(maps),
        "states": states,
        "failed": failed,
    }


def hardware() -> str:
    cpu = platform.processor() or platform.machine()
    mem = ""
    meminfo = Path("/proc/meminfo")
    if meminfo.exists():
        for line in meminfo.read_text().splitlines():
            if line.startswith("MemTotal:"):
                kib = int(line.split()[1])
                mem = f", {kib / 1024 / 1024:.1f} GiB"
                break
    cores = os.cpu_count() or "?"
    return (
        f"{platform.system()} {platform.machine()} {cpu}, {cores} CPUs{mem}, "
        f"python {platform.python_version()}"
    )


def run_once(client: Airflow, workers: int, timeout: int) -> dict:
    print(flush=True)
    print("Watch pods:   kubectl get pods -A -w", flush=True)
    print("Airflow Grid: http://127.0.0.1:8080  (DAG duckdb_scale, Grid tab)", flush=True)
    print(f"triggering workers={workers}", flush=True)
    client.unpause()
    run_id = client.trigger(workers)
    print(f"dag_run_id={run_id}", flush=True)
    dag_run = client.wait_run(run_id, timeout)
    tasks = client.task_instances(run_id)
    summary = summarize(tasks)
    summary["workers"] = workers
    summary["run_id"] = run_id
    summary["state"] = dag_run.get("state")
    client.print_reduce_log(run_id)
    print(
        f"workers={workers} map_wall_s={summary['map_wall_s']:.1f} "
        f"total_s={summary['total_s']:.1f} state={summary['state']}",
        flush=True,
    )
    if summary["state"] != "success" or summary["failed"]:
        print(json.dumps(summary["states"], indent=2, sort_keys=True))
        raise SystemExit(f"dag run {run_id} did not succeed")
    return summary


def print_table(rows: list[dict]) -> None:
    baseline = rows[0]["map_wall_s"] if rows else 0.0
    print()
    print(f"hardware: {hardware()}")
    print()
    print("| workers | map wall (s) | total (s) | map speedup vs 1 | state |")
    print("| ---: | ---: | ---: | ---: | --- |")
    for row in rows:
        speedup = baseline / row["map_wall_s"] if row["map_wall_s"] else 0.0
        print(
            f"| {row['workers']} | {row['map_wall_s']:.1f} | {row['total_s']:.1f} | "
            f"{speedup:.2f}x | {row['state']} |"
        )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--bench", action="store_true")
    parser.add_argument("--base-url", default="http://127.0.0.1:8080")
    parser.add_argument("--timeout", type=int, default=1500)
    args = parser.parse_args()
    client = Airflow(args.base_url)
    client.wait_until_healthy(180)
    counts = [1, 2, 4] if args.bench else [args.workers]
    for workers in counts:
        if not 1 <= workers <= planning.PARTITION_DAYS:
            raise SystemExit(f"workers must be 1..{planning.PARTITION_DAYS} so each pod gets a day")
    rows = [run_once(client, workers, args.timeout) for workers in counts]
    if args.bench:
        print_table(rows)
    else:
        print(f"hardware: {hardware()}")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        sys.exit(130)
