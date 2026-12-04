#!/usr/bin/env python3
"""Trigger duckdb_scale and print the map-phase wall clock and the total."""

from __future__ import annotations

import argparse
import csv
import json
import os
import platform
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import UTC, datetime
from pathlib import Path

import bench_stats

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "airflow" / "dags"))

import planning  # noqa: E402

DAG_ID = "duckdb_scale"
TERMINAL = {"success", "failed"}


class RunFailed(SystemExit):
    """A finished dag run whose tasks did not all succeed."""

    def __init__(self, summary: dict) -> None:
        self.summary = summary
        super().__init__(f"dag run {summary.get('run_id')} did not succeed")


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

    def trigger(self, workers: int, query: str) -> str:
        stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%f")
        run_id = f"scale-w{workers}-{query}-{stamp}"
        logical = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        payload = {
            "dag_run_id": run_id,
            "logical_date": logical,
            "conf": {"workers": workers, "query": query},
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
            try:
                status, body = self.call("GET", path)
            except (urllib.error.URLError, TimeoutError, ConnectionError) as exc:
                print(f"waiting for dag run {run_id} (api unreachable: {exc})", flush=True)
                time.sleep(5)
                continue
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

    def log_events(self, run_id: str, task_id: str, map_index: int) -> tuple[int, list[str]]:
        status, body = self.call(
            "GET",
            f"/api/v2/dags/{DAG_ID}/dagRuns/{run_id}/taskInstances/{task_id}/logs/1"
            f"?full_content=true&map_index={map_index}",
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
        return status, events

    def failure_excerpt(self, run_id: str, workers: int) -> str:
        for index in range(max(workers, 1)):
            _status, events = self.log_events(run_id, "map_aggregate", index)
            for line in events:
                if "OutOfMemory" not in line and "MemoryError" not in line:
                    continue
                text = line.split("] ", 1)[-1].strip()
                return text[:240]
        return ""

    def map_query_seconds(self, run_id: str, workers: int) -> list[float]:
        found: list[float] = []
        for index in range(workers):
            _status, events = self.log_events(run_id, "map_aggregate", index)
            for line in events:
                if "MAP_RESULT" not in line:
                    continue
                payload = json.loads(line[line.index("MAP_RESULT") + len("MAP_RESULT") :])
                found.append(float(payload["query_seconds"]))
                break
        return found

    def print_reduce_log(self, run_id: str) -> None:
        status, events = self.log_events(run_id, "reduce_aggregate", -1)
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
    cpu = platform.machine()
    cpuinfo = Path("/proc/cpuinfo")
    hypervisor = False
    if cpuinfo.exists():
        for line in cpuinfo.read_text().splitlines():
            if line.startswith("model name"):
                cpu = line.split(":", 1)[1].strip()
            elif line.startswith("flags") and "hypervisor" in line.split():
                hypervisor = True
    mem = ""
    meminfo = Path("/proc/meminfo")
    if meminfo.exists():
        for line in meminfo.read_text().splitlines():
            if line.startswith("MemTotal:"):
                kib = int(line.split()[1])
                mem = f", {kib / 1024 / 1024:.1f} GiB"
                break
    cores = os.cpu_count() or "?"
    guest = ", KVM guest" if hypervisor else ""
    return (
        f"{platform.system()} {platform.machine()}{guest}, {cpu}, {cores} vCPU{mem}, "
        f"python {platform.python_version()}"
    )


def run_once(
    client: Airflow,
    workers: int,
    query: str,
    timeout: int,
    *,
    quiet: bool = False,
) -> dict:
    if not quiet:
        print(flush=True)
        print("Watch pods:   kubectl get pods -A -w", flush=True)
        print("Airflow Grid: http://127.0.0.1:8080  (DAG duckdb_scale, Grid tab)", flush=True)
    print(f"triggering workers={workers} query={query}", flush=True)
    client.unpause()
    run_id = client.trigger(workers, query)
    print(f"dag_run_id={run_id}", flush=True)
    dag_run = client.wait_run(run_id, timeout)
    tasks = client.task_instances(run_id)
    summary = summarize(tasks)
    summary["workers"] = workers
    summary["query"] = query
    summary["run_id"] = run_id
    summary["state"] = dag_run.get("state")
    query_seconds = client.map_query_seconds(run_id, workers)
    if len(query_seconds) == workers:
        compute = max(query_seconds)
        summary["compute_s"] = compute
        summary["startup_s"] = bench_stats.startup_seconds(summary["map_wall_s"], compute)
    else:
        summary["compute_s"] = None
        summary["startup_s"] = None
        print(
            f"warning: parsed {len(query_seconds)} MAP_RESULT lines for {workers} pods",
            flush=True,
        )
    if not quiet:
        client.print_reduce_log(run_id)
    compute_text = "n/a" if summary["compute_s"] is None else f"{summary['compute_s']:.1f}"
    startup_text = "n/a" if summary["startup_s"] is None else f"{summary['startup_s']:.1f}"
    print(
        f"workers={workers} query={query} map_wall_s={summary['map_wall_s']:.1f} "
        f"total_s={summary['total_s']:.1f} compute_s={compute_text} "
        f"startup_s={startup_text} state={summary['state']}",
        flush=True,
    )
    if summary["state"] != "success" or summary["failed"]:
        print(json.dumps(summary["states"], indent=2, sort_keys=True))
        raise RunFailed(summary)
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


MATRIX_ROWS = (4_000_000, 20_000_000, 50_000_000, 100_000_000)
MATRIX_WORKERS = (1, 2, 4, 8)
MATRIX_QUERIES = ("light", "heavy")
MATRIX_REPS = 3
CSV_FIELDS = [
    "rows",
    "partitions",
    "query",
    "workers",
    "rep",
    "map_wall_s",
    "total_s",
    "compute_s",
    "startup_s",
    "checksum_ok",
    "state",
    "error",
]


def result_stem() -> Path:
    day = datetime.now(UTC).strftime("%Y-%m-%d")
    cores = os.cpu_count() or 0
    name = f"linux-{platform.machine()}-kvm-{cores}vcpu-{day}"
    return Path("results") / name


def generate_table(rows: int) -> None:
    print(f"generating rows={rows}", flush=True)
    subprocess.run(["kubectl", "config", "use-context", "kind-duckdb-scale"], check=True)
    subprocess.run(
        [
            "kubectl",
            "-n",
            "lakehouse",
            "delete",
            "job",
            "generate-trips",
            "--ignore-not-found",
            "--wait=true",
        ],
        check=True,
    )
    manifest = Path("k8s/generator-job.yaml").read_text().replace("__DEMO_ROWS__", str(rows))
    subprocess.run(["kubectl", "apply", "-f", "-"], input=manifest, text=True, check=True)
    waited = subprocess.run(
        [
            "kubectl",
            "-n",
            "lakehouse",
            "wait",
            "--for=condition=complete",
            "job/generate-trips",
            "--timeout=3600s",
        ],
        check=False,
    )
    subprocess.run(["kubectl", "-n", "lakehouse", "logs", "job/generate-trips"], check=False)
    if waited.returncode != 0:
        raise SystemExit(f"could not generate {rows} rows")


def _checksum_ok(client: Airflow, run_id: str) -> bool | None:
    _status, events = client.log_events(run_id, "reduce_aggregate", -1)
    for line in events:
        if "REDUCE_RESULT" not in line:
            continue
        payload = json.loads(line[line.index("REDUCE_RESULT") + len("REDUCE_RESULT") :])
        return bool(payload.get("checksum_ok"))
    return None


def _load_runs(path: Path) -> list[dict]:
    if not path.exists():
        return []
    with path.open(newline="") as handle:
        return list(csv.DictReader(handle))


def _already_recorded(runs: list[dict], rows: int, query: str, workers: int, rep: int) -> bool:
    for run in runs:
        if (
            str(run.get("rows")) == str(rows)
            and run.get("query") == query
            and str(run.get("workers")) == str(workers)
            and str(run.get("rep")) == str(rep)
            and run.get("state") == "success"
        ):
            return True
    return False


def _cell_failed(runs: list[dict], rows: int, query: str, workers: int) -> bool:
    """A failed cell is not retried. More workers at the same size still run."""
    return any(
        str(run.get("rows")) == str(rows)
        and run.get("query") == query
        and str(run.get("workers")) == str(workers)
        and run.get("state") == "failed"
        for run in runs
    )


def _size_already_loaded(runs: list[dict], rows: int) -> bool:
    return any(str(run.get("rows")) == str(rows) and run.get("state") == "success" for run in runs)


def _write_csv(path: Path, runs: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=CSV_FIELDS)
        writer.writeheader()
        for run in runs:
            writer.writerow({key: run.get(key, "") for key in CSV_FIELDS})


def _fmt(value: float | None) -> str:
    if value is None:
        return ""
    return f"{value:.1f}"


def write_markdown(path: Path, runs: list[dict], notes: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = [
        f"# Benchmark matrix {path.stem}",
        "",
        f"Hardware: {hardware()}",
        "",
        "Pod budget, from `airflow/dags/planning.py`: "
        f"request {planning.POD_CPU_REQUEST} CPU / {planning.POD_MEMORY_REQUEST}, "
        f"limit {planning.POD_CPU_LIMIT} CPU / {planning.POD_MEMORY_LIMIT}.",
        "",
        f"Partitions: {planning.PARTITION_DAYS} days starting {planning.START.isoformat()}.",
        "",
        "Each cell is three runs. `compute` is the median of the slowest map pod's",
        "`query_seconds`. `startup` is map wall minus that compute, floored at zero.",
        "Blank cells were not measured.",
        "",
    ]
    if notes:
        lines.extend(notes)
        lines.append("")
    failed_runs = [run for run in runs if run.get("state") == "failed"]
    if failed_runs:
        lines.append("Cells that failed and were not retried:")
        lines.append("")
        for run in failed_runs:
            detail = run.get("error") or "no error text recorded"
            wall = run.get("map_wall_s") or "n/a"
            total = run.get("total_s") or "n/a"
            lines.append(
                f"- rows={run.get('rows')} query={run.get('query')} "
                f"workers={run.get('workers')} rep={run.get('rep')} "
                f"map_wall_s={wall} total_s={total}: {detail}"
            )
        lines.append("")
    groups: dict[tuple[int, str, int], list[dict]] = {}
    for run in runs:
        if run.get("state") != "success":
            continue
        key = (int(run["rows"]), str(run["query"]), int(run["workers"]))
        groups.setdefault(key, []).append(run)
    header = (
        "| rows | query | workers | map wall med (min–max) | total med (min–max) "
        "| compute med (min–max) | startup med (min–max) |"
    )
    lines.append(header)
    lines.append("| ---: | --- | ---: | --- | --- | --- | --- |")
    for key in sorted(groups):
        bucket = groups[key]
        cells = []
        for field in ("map_wall_s", "total_s", "compute_s", "startup_s"):
            values = [float(item[field]) for item in bucket if item.get(field) not in {None, ""}]
            if not values:
                cells.append("")
                continue
            stats = bench_stats.span(values)
            cells.append(f"{stats['median']:.1f} ({stats['min']:.1f}–{stats['max']:.1f})")
        rows, query, workers = key
        lines.append(
            f"| {rows} | {query} | {workers} | {cells[0]} | {cells[1]} | {cells[2]} | {cells[3]} |"
        )
    lines.append("")
    path.write_text("\n".join(lines) + "\n")


def run_matrix(client: Airflow, timeout: int) -> None:
    stem = result_stem()
    csv_path = stem.with_suffix(".csv")
    md_path = stem.with_suffix(".md")
    png_path = stem.with_suffix(".png")
    runs: list[dict] = _load_runs(csv_path)
    notes: list[str] = []
    stopped = False
    print(f"writing {csv_path} ({len(runs)} rows already recorded)", flush=True)
    for rows in MATRIX_ROWS:
        if _size_already_loaded(runs, rows):
            print(f"reusing generated table rows={rows}", flush=True)
        else:
            try:
                generate_table(rows)
            except SystemExit as exc:
                notes.append(f"- Stopped at {rows} rows: {exc}")
                print(notes[-1], flush=True)
                break
        for query in MATRIX_QUERIES:
            for workers in MATRIX_WORKERS:
                if _cell_failed(runs, rows, query, workers):
                    print(
                        f"skip failed cell rows={rows} query={query} workers={workers}",
                        flush=True,
                    )
                    continue
                for rep in range(1, MATRIX_REPS + 1):
                    if _already_recorded(runs, rows, query, workers, rep):
                        print(
                            f"skip rows={rows} query={query} workers={workers} rep={rep}",
                            flush=True,
                        )
                        continue
                    print(
                        f"matrix rows={rows} query={query} workers={workers} rep={rep}",
                        flush=True,
                    )
                    try:
                        summary = run_once(client, workers, query, timeout, quiet=True)
                    except RunFailed as exc:
                        summary = exc.summary
                        reason = client.failure_excerpt(str(summary.get("run_id")), workers)
                        print(f"cell failed: {reason or exc}", flush=True)
                        runs.append(
                            {
                                "rows": rows,
                                "partitions": planning.PARTITION_DAYS,
                                "query": query,
                                "workers": workers,
                                "rep": rep,
                                "map_wall_s": _fmt(summary.get("map_wall_s")),
                                "total_s": _fmt(summary.get("total_s")),
                                "compute_s": _fmt(summary.get("compute_s")),
                                "startup_s": _fmt(summary.get("startup_s")),
                                "checksum_ok": "",
                                "state": "failed",
                                "error": reason,
                            }
                        )
                        _write_csv(csv_path, runs)
                        write_markdown(md_path, runs, notes)
                        break
                    except SystemExit as exc:
                        notes.append(
                            f"- Stopped at rows={rows} query={query} workers={workers} "
                            f"rep={rep}: {exc}"
                        )
                        print(notes[-1], flush=True)
                        stopped = True
                        break
                    checksum = _checksum_ok(client, summary["run_id"])
                    if checksum is False:
                        notes.append(f"- Checksum failed for {summary['run_id']}")
                        print(notes[-1], flush=True)
                        stopped = True
                        break
                    runs.append(
                        {
                            "rows": rows,
                            "partitions": planning.PARTITION_DAYS,
                            "query": query,
                            "workers": workers,
                            "rep": rep,
                            "map_wall_s": f"{summary['map_wall_s']:.3f}",
                            "total_s": f"{summary['total_s']:.3f}",
                            "compute_s": _fmt(summary["compute_s"]),
                            "startup_s": _fmt(summary["startup_s"]),
                            "checksum_ok": checksum,
                            "state": summary["state"],
                        }
                    )
                    _write_csv(csv_path, runs)
                    write_markdown(md_path, runs, notes)
                if stopped:
                    break
            if stopped:
                break
        if stopped:
            break
    write_markdown(md_path, runs, notes)
    try:
        import plot_matrix

        plot_matrix.write_chart(csv_path, png_path, title=hardware())
        print(f"wrote {png_path}", flush=True)
    except Exception as exc:
        notes.append(f"- Chart was not written: {exc}")
        write_markdown(md_path, runs, notes)
        print(notes[-1], flush=True)
    print(f"wrote {md_path}", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--query", default="light")
    parser.add_argument("--bench", action="store_true")
    parser.add_argument("--matrix", action="store_true")
    parser.add_argument("--base-url", default="http://127.0.0.1:8080")
    parser.add_argument("--timeout", type=int, default=3600)
    args = parser.parse_args()
    query = planning.normalize_query(args.query)
    client = Airflow(args.base_url)
    client.wait_until_healthy(180)
    if args.matrix:
        for workers in MATRIX_WORKERS:
            if workers > planning.PARTITION_DAYS:
                raise SystemExit(f"workers {workers} exceed {planning.PARTITION_DAYS} partitions")
        run_matrix(client, args.timeout)
        return
    counts = [1, 2, 4] if args.bench else [args.workers]
    for workers in counts:
        if not 1 <= workers <= planning.PARTITION_DAYS:
            raise SystemExit(f"workers must be 1..{planning.PARTITION_DAYS} so each pod gets a day")
    rows = [run_once(client, workers, query, args.timeout) for workers in counts]
    if args.bench:
        print_table(rows)
    else:
        print(f"hardware: {hardware()}")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        sys.exit(130)
