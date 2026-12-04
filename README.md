# DuckDB on Kubernetes, locally

A laptop-sized kind cluster that runs a map/reduce over an Iceberg table.
Airflow starts one DuckDB pod per partition group, then one pod that merges
the partial aggregates. It is a teaching demo of that pod pattern.

It is not [DuckDB Scales](https://duckdb.org/). DuckDB Labs and AWS announced
Scales at re:Invent in December 2026. Scales is available in Athena first, and
an open-source release is planned for the first half of 2027.

```mermaid
flowchart LR
  subgraph host [your machine]
    just[just up / data / demo]
  end
  subgraph kind [kind cluster]
    gen[generator Job<br/>PyIceberg + PyArrow]
    minio[(MinIO)]
    rest[Iceberg REST fixture]
    airflow[Airflow 3.4<br/>LocalExecutor]
    map[DuckDB map pods]
    reduce[DuckDB reduce pod]
  end
  just --> airflow
  gen --> rest
  gen --> minio
  rest --> minio
  airflow -->|KubernetesPodOperator.expand| map
  airflow --> reduce
  map -->|iceberg + httpfs| rest
  map -->|partial Parquet| minio
  reduce -->|read partials| minio
  reduce -->|small summary table| rest
```

## What you should see

Thirty-two day partitions of synthetic taxi-like trips live in one Iceberg
table, plus a six-row vendor dimension. `just demo workers=4` asks Airflow to
run four map pods at the same time. Each pod attaches the REST catalog,
filters its days, and writes a Parquet aggregate to MinIO. The reduce pod
sums those files, writes `s3://warehouse/results/<run-id>/summary.parquet`,
and overwrites the small Iceberg table `demo.trip_summary`.

`query=light` is one `GROUP BY payment_type`. `query=heavy` joins the vendor
table, groups by vendor, payment type, and day, groups again by hour, computes
`quantile_cont` percentiles, and ranks hours with `row_number()`. The
percentiles and the rank are local to each pod's slice. The reduce step only
sums the additive columns, so the trip count stays exact.

Watch both of these while it runs:

```bash
kubectl get pods -A -w
```

Airflow UI: <http://127.0.0.1:8080>. Open the `duckdb_scale` DAG and the Grid
tab. The UI does not ask for a password (`simple_auth_manager_all_admins` is
on). That is only safe because the API is bound to localhost.

## Prerequisites

Install these on the Mac that will run the cluster. The pinned versions are
the ones this repo was written against. Newer patch releases of kind and
kubectl usually work. The container images are pinned exactly.

| Tool | Pin | Notes |
| --- | --- | --- |
| Docker | Docker Desktop or Colima | Same daemon `kind` uses. `docker ps` must work. |
| kind | 0.33.0 | Node image `kindest/node:v1.37.0`. kube-proxy runs in nftables mode. |
| kubectl | 1.37.3 | |
| just | 1.59.0 | Command runner. There is no Makefile. |
| Python | 3.12 | Only for `scripts/trigger_demo.py` on the host. |

Helm is not required. Helm 4.3.2 is the current release, and the Airflow
community chart can install Airflow, but that chart also starts Redis, statsd,
and several extra pods. This demo applies the manifests in `k8s/` so a laptop
can boot a smaller stack.

Give Docker **4 CPUs and 8 GB of memory** for the default demo (4 million
rows, light query, two workers). **10 GB** is more comfortable. The larger
sizes in the matrix below were measured on a 4-vCPU, 15.6 GiB guest, with
each map pod limited to 1 CPU and 3Gi. On a Mac with 8 or more cores and
16 GB, try `just data rows=50000000` and `just demo workers=4 query=heavy`.
Colima:

```bash
colima start --cpu 4 --memory 8 --disk 40
```

Docker Desktop: Settings, Resources. Leave host ports **8080**, **9000**, and
**9001** free. Images are multi-arch where they are pulled (MinIO, Postgres,
the REST fixture, the Airflow and Python bases). The worker image and the
Airflow image are built on the host and loaded with `kind load docker-image`,
so an Apple Silicon Mac and an Intel Mac each get their own architecture.

The lakehouse is ephemeral. `just down`, or a restart of the MinIO or catalog
pod, drops the table. Run `just data` again after that.

## Quickstart

```bash
just up
just data                  # 4,000,000 rows, 32 day partitions, light enough for a laptop
just demo workers=2        # light query, two map pods
just bench                 # light query, workers 1 then 2 then 4, on the loaded table
just down
```

`just demo` stays on the light query so a laptop finishes quickly.
`just demo workers=2 query=heavy` runs the join, percentiles, and window on
the same table. `just data rows=500000` builds a smaller table. The partition
count stays 32, so `workers` must be between 1 and 32. 1, 2, 4, 8, 16, and 32
split the days evenly. On a Mac with 8 or more cores and 16 GB of memory, a
useful larger try is `just data rows=50000000` and
`just demo workers=4 query=heavy`.
`just bench-matrix` regenerates 4M, 20M, 50M, and 100M and runs workers
1, 2, 4, and 8 for both queries, three times each. That is a long run. A cell
that runs out of memory is recorded and skipped; later worker counts at that
size still run. Map and reduce pods request 250m CPU and 1Gi memory, and they
are limited to 1 CPU and 3Gi.

MinIO console: <http://127.0.0.1:9001> (`minioadmin` / `minioadmin`).
These passwords are for the local demo only.

## How to read the results

`just demo` prints clocks taken from the Airflow task instances and from
`MAP_RESULT` in the pod logs:

- **map wall** is the last map pod finish minus the first map pod start. The
  pods overlap, so this is the parallel phase, including scheduling and
  container start.
- **total** is the reduce pod finish minus that same first map start.
- **compute** is the slowest map pod's `query_seconds` (the DuckDB statement
  only, after the catalog attach).
- **startup** is map wall minus compute, floored at zero. It is scheduling,
  container start, extension load, catalog attach, and any skew between pods.

Each map pod prints `MAP_RESULT` with `query_seconds` and `trips`. The reduce
pod prints `REDUCE_RESULT`. `checksum_ok` is true when the sum of the partials
equals the row count the generator recorded in `s3://warehouse/demo/_meta.json`.

`just bench` prints the light-query runs as a markdown table. `just bench-matrix`
writes `results/<hardware>-<date>.csv` (one row per repetition) and a markdown
file with the median and the min/max. A PNG of the medians is written when
matplotlib is installed (`pip install matplotlib`). On one machine that
speedup should be read with the caveats below.

## Why this catalog

`apache/iceberg-rest-fixture:1.10.1` is the lightest REST catalog that lines
up with the pinned clients:

- One JVM process. The default backend is a SQLite JDBC catalog, so there is
  no extra Postgres just for Iceberg.
- The image is published for `linux/amd64` and `linux/arm64`.
- PyIceberg 0.12.0's own CI locks this tag.
- DuckDB 2.0.1 attaches it with `AUTHORIZATION_TYPE 'NONE'` and reads the
  table files from MinIO through an S3 secret (`ACCESS_DELEGATION_MODE 'none'`,
  because the fixture does not vend credentials).

Lakekeeper, Apache Polaris, and Nessie all need another database or more
moving parts. The fixture's metadata database lives inside the pod and is
lost when the pod is replaced. That is acceptable here.

The generator writes the big table with PyIceberg and PyArrow, which is the
client the fixture is tested with. DuckDB 2.0.1 can write Iceberg, but a
multi-million-row load through the fixture's staged-create and commit
endpoints is a poor thing to depend on for a first-run demo. Map pods **read**
with DuckDB's `iceberg` and `httpfs` extensions. They write partial aggregates
as Parquet. The reduce pod computes in DuckDB, writes the summary Parquet with
DuckDB, and commits that small result as Iceberg with PyIceberg.

MinIO's own images no longer pull anonymously from Docker Hub or Quay. The
manifest pins Chainguard's build of MinIO `RELEASE.2026-09-22T19-25-18Z` by
digest (`cgr.dev/chainguard/minio@sha256:bd014394a80898e68c149f2311fdf8d5a2c2f3bb2c33b9327ae6d02b4b065ae1`).

## Versions

| Component | Pin |
| --- | --- |
| DuckDB | 2.0.1 |
| Airflow | 3.4.0 (Python 3.12 image) |
| Kubernetes provider | 10.25.0, constraints `constraints-3.4.0/constraints-3.12.txt` |
| PyIceberg | 0.12.0 |
| PyArrow | 25.0.1 |
| boto3 | 1.43.117 |
| NumPy | 2.5.4 |
| Worker base | `python:3.12.16-slim-bookworm` |
| Airflow base | `apache/airflow:3.4.0-python3.12` |
| Postgres | `postgres:16.16-alpine3.24` |
| Iceberg REST | `apache/iceberg-rest-fixture:1.10.1` |
| kind node | `kindest/node:v1.37.0@sha256:a1ed56cfb0e7b93589bdf97c8cd566405a265939e3620fc4f5de89adff580ae5` |
| Ruff | 0.17.6 |

`versions.env` is the checklist. `tests/test_wiring.py` fails if a pin is
deleted from the repo.

## Caveats

Timings are from one machine and a small number of rows. The pods share that
machine's CPU, memory, and disk. Scaling is not linear. It often flattens, and
with very small slices the overhead of starting a pod can dominate the query.
Treat the table as a way to see the map/reduce pod pattern, not as a benchmark
of DuckDB on a cluster.

This is not DuckDB Scales. Scales is the multi-node engine DuckDB Labs and AWS
announced at re:Invent in December 2026. It is available in Athena first. An
open-source release is planned for the first half of 2027. Nothing in this
repository implements Scales, talks to Athena, or claims that DuckDB itself
shards a query across pods. The split is ordinary SQL filters on day
partitions, one process per pod.

Other limits:

- The metadata database, MinIO, and the SQLite catalog are emptyDir or
  container-local. They do not survive `just down`.
- Airflow uses `SimpleAuthManager` with all-admins enabled. Do not publish
  port 8080.
- Day-partition pruning depends on the DuckDB Iceberg extension. `compute`
  is the place to see whether a worker did less DuckDB work than a one-worker
  run. The wall clock still includes pod startup.
- `just bench` and `just bench-matrix` run shapes one after another, so later
  repetitions are warm. The median of three runs still includes that.
- Percentiles and the hour rank in `query=heavy` are computed inside each map
  pod. They are not merged into a global percentile. The checksum covers the
  trip count only.
- Airflow parallelism is 16, so eight map pods are not queued by the scheduler.
  Eight pods on a 4-core machine still share four CPUs because each pod's
  limit is 1 CPU.
- The scheduler container requests 1Gi and is limited to 3Gi. LocalExecutor
  starts one process per map task, and eight of those processes need that
  headroom. The matrix below ran with this limit.

## Measured results

Two measurements, both on the same Linux guest. This is not a Mac. Apple
Silicon, Docker Desktop, and Colima were not run.

### Earlier bench, 8 day partitions

One pass of `just bench` before the table moved to 32 partitions. Light query
only, one run per worker count, 4,000,000 rows, days `2024-01-01` through
`2024-01-08`. `checksum_ok` was true on all three runs.

| | |
| --- | --- |
| Hardware | Linux x86_64, KVM guest, Intel Xeon, 4 vCPU, 15.6 GiB RAM |

| workers | map wall (s) | total (s) | map speedup vs 1 |
| ---: | ---: | ---: | ---: |
| 1 | 5.8 | 11.9 | 1.00x |
| 2 | 5.7 | 11.7 | 1.02x |
| 4 | 6.1 | 12.7 | 0.95x |

The wall clock barely moved. Most of the 6s map wall was pod startup.

### Matrix, 32 day partitions, 2026-12-04

| | |
| --- | --- |
| Hardware | Linux x86_64, KVM guest, Intel Xeon, 4 vCPU, 15.6 GiB RAM |
| Partitions | 32 days, `2024-01-01` through `2024-02-01` |
| Repetitions | 3 per cell that succeeded. The table is the median, with min–max. |
| Pod budget | request 250m CPU / 1Gi, limit 1 CPU / 3Gi |
| Checksum | `checksum_ok: true` on all 87 successful runs |

Raw rows, the same table, and the chart:

- `results/linux-x86_64-kvm-4vcpu-2026-12-04.csv`
- `results/linux-x86_64-kvm-4vcpu-2026-12-04.md`
- `results/linux-x86_64-kvm-4vcpu-2026-12-04.png`

| rows | query | workers | map wall med (min–max) | total med (min–max) | compute med (min–max) | startup med (min–max) |
| ---: | --- | ---: | --- | --- | --- | --- |
| 4000000 | heavy | 1 | 5.7 (5.7–5.7) | 11.9 (11.6–12.5) | 1.0 (0.9–1.2) | 4.7 (4.5–4.7) |
| 4000000 | heavy | 2 | 5.8 (5.8–5.8) | 11.8 (11.8–11.9) | 0.6 (0.5–0.6) | 5.2 (5.1–5.3) |
| 4000000 | heavy | 4 | 6.0 (6.0–6.0) | 12.6 (12.5–12.9) | 0.5 (0.5–0.5) | 5.5 (5.5–5.6) |
| 4000000 | heavy | 8 | 7.1 (7.0–7.2) | 13.8 (13.0–13.8) | 0.8 (0.8–0.9) | 6.2 (6.2–6.3) |
| 4000000 | light | 1 | 5.9 (5.7–6.2) | 12.5 (11.7–12.8) | 0.5 (0.5–0.5) | 5.3 (5.2–5.7) |
| 4000000 | light | 2 | 5.8 (5.7–5.9) | 11.7 (11.7–12.7) | 0.3 (0.3–0.3) | 5.5 (5.4–5.6) |
| 4000000 | light | 4 | 6.0 (5.9–6.1) | 12.8 (12.4–12.8) | 0.3 (0.3–0.3) | 5.7 (5.6–5.8) |
| 4000000 | light | 8 | 6.8 (6.7–6.9) | 12.6 (12.5–13.7) | 0.6 (0.5–0.6) | 6.3 (6.1–6.4) |
| 20000000 | heavy | 1 | 9.3 (9.2–9.6) | 15.9 (15.5–16.0) | 4.7 (4.4–4.8) | 4.8 (4.7–4.8) |
| 20000000 | heavy | 2 | 5.7 (5.7–8.0) | 12.1 (11.9–14.0) | 2.3 (2.1–2.6) | 3.6 (3.5–5.4) |
| 20000000 | heavy | 4 | 7.9 (5.9–8.0) | 14.5 (12.0–14.6) | 2.0 (1.9–2.1) | 5.9 (4.0–6.0) |
| 20000000 | heavy | 8 | 8.9 (8.7–9.5) | 15.6 (14.9–15.6) | 2.0 (1.9–2.2) | 7.0 (6.4–7.4) |
| 20000000 | light | 1 | 5.7 (5.7–5.7) | 12.5 (11.6–12.5) | 2.0 (1.9–2.0) | 3.7 (3.6–3.8) |
| 20000000 | light | 2 | 5.9 (5.8–5.9) | 12.2 (12.0–12.6) | 1.2 (1.1–1.2) | 4.7 (4.7–4.8) |
| 20000000 | light | 4 | 6.0 (6.0–6.1) | 12.9 (12.6–12.9) | 1.0 (0.9–1.0) | 5.0 (5.0–5.1) |
| 20000000 | light | 8 | 7.1 (6.9–8.2) | 13.8 (13.5–14.7) | 1.1 (1.0–1.7) | 6.0 (5.7–6.4) |
| 50000000 | heavy | 2 | 10.7 (10.5–11.4) | 17.5 (16.4–17.5) | 5.7 (5.7–5.8) | 4.9 (4.8–5.7) |
| 50000000 | heavy | 4 | 9.7 (9.6–10.2) | 15.7 (15.5–16.9) | 4.4 (4.4–4.5) | 5.3 (5.1–5.8) |
| 50000000 | heavy | 8 | 12.4 (12.0–13.1) | 18.8 (17.9–19.0) | 4.6 (4.4–4.6) | 7.9 (7.6–8.5) |
| 50000000 | light | 1 | 10.0 (10.0–10.1) | 16.9 (16.8–16.9) | 5.1 (4.3–5.2) | 4.9 (4.9–5.7) |
| 50000000 | light | 2 | 5.8 (5.8–7.8) | 11.8 (11.8–14.4) | 2.5 (2.5–2.7) | 3.3 (3.3–5.1) |
| 50000000 | light | 4 | 5.9 (5.9–6.0) | 11.7 (11.7–12.2) | 2.2 (2.1–2.2) | 3.8 (3.7–3.9) |
| 50000000 | light | 8 | 9.8 (9.3–9.9) | 16.0 (15.7–16.2) | 2.4 (2.2–2.8) | 7.2 (7.0–7.4) |
| 100000000 | heavy | 4 | 14.1 (14.1–14.4) | 20.5 (20.5–20.7) | 8.7 (8.5–9.0) | 5.4 (5.1–5.9) |
| 100000000 | heavy | 8 | 16.3 (16.1–16.7) | 22.4 (22.3–22.9) | 9.4 (8.7–9.4) | 7.4 (6.9–7.4) |
| 100000000 | light | 1 | 15.0 (13.7–15.0) | 20.8 (20.0–21.0) | 9.2 (8.9–10.3) | 4.8 (4.7–5.7) |
| 100000000 | light | 2 | 9.0 (9.0–9.4) | 15.5 (15.2–15.6) | 4.3 (4.3–4.5) | 4.7 (4.7–4.9) |
| 100000000 | light | 4 | 10.0 (9.2–10.2) | 16.0 (15.7–16.8) | 4.3 (4.2–4.7) | 5.3 (4.9–6.0) |
| 100000000 | light | 8 | 11.8 (11.4–12.5) | 18.5 (18.2–19.0) | 4.8 (4.6–4.9) | 7.1 (6.7–7.6) |

Reading, from these medians only:

- At 4 million rows, DuckDB compute is about 0.3–1.0s and startup is about 5–6s. The map wall stays near 6s from 1 to 4 workers, and it is higher at 8 workers. Extra pods do not pay for themselves.
- The light query's map wall first drops at 50 million rows: 10.0s with 1 worker (range 10.0–10.1) and 5.8s with 2 workers (range 5.8–7.8). At 20 million light rows, compute falls from 2.0s to 1.2s, and the map wall stays near 6s because startup is still larger than the query.
- The heavy query's map wall first drops at 20 million rows: 9.3s with 1 worker (range 9.2–9.6) and 5.7s with 2 workers (range 5.7–8.0). Compute falls from 4.7s to 2.3s. That is the smallest size in this matrix where the heavy query's wall clock improves, on this 4-vCPU guest.
- Past 2 workers the wall flattens, then gets worse at 8. At 100 million light rows, compute is 4.3s at both 2 and 4 workers. Every completed 8-worker cell has a higher map-wall median than the 4-worker cell. Startup at 8 workers is about 6–8s. The pods are limited to 1 CPU each and share the machine's 4 cores.
- The heavy query does not fit in one 3Gi pod at 50 million rows, or in one or two pods at 100 million rows. DuckDB stopped itself at 2.3 GiB / 2.3 GiB (its message, inside the 3Gi container limit). Those three cells were one attempt each and were not repeated. With the scan split further, the same sizes completed: 50 million heavy at 2, 4, and 8 workers, and 100 million heavy at 4 and 8 workers. There is no 1-worker heavy baseline at 50 million or 100 million, so those rows have no wall-clock comparison against a single pod.
- 100 million rows did fit on disk. After that load, 225 GiB of 254 GiB were still free. The generator finished. The limit that stopped cells was the per-pod DuckDB memory limit, not the disk.

Not run: worker counts other than 1, 2, 4, and 8; row counts other than 4, 20, 50, and 100 million; the second and third repetitions of the three out-of-memory cells; Apple Silicon, Docker Desktop, and Colima; the manual kind workflow in `.github/workflows/e2e.yml`. The Mac sizes above are a suggestion for a larger laptop. They are not timings from a Mac.

## Develop

```bash
python3 -m pip install ruff==0.17.6
ruff check .
ruff format --check .
python3 -m unittest tests.test_planning tests.test_wiring
```

The DAG import test needs Airflow 3.4.0 and
`apache-airflow-providers-cncf-kubernetes==10.25.0` with the 3.4.0 constraints
file. CI runs that import. `.github/workflows/e2e.yml` is a manual kind run
with a smaller row count. It is not required for pull requests.

`just up` loads `duckdb-worker:local` and `airflow-demo:local` with
`kind load docker-image`. kind 0.33 passes `--all-platforms` to containerd,
which fails for a single-arch slice of a multi-arch index, so Postgres, the
REST fixture, and MinIO are imported with `docker save | ctr images import`.
MinIO is retagged `minio:pinned` from the digest in `versions.env` because a
digest-only name does not survive that import.

Changing the number of days means editing `PARTITION_DAYS` in
`airflow/dags/planning.py`, then `just up` and `just data` again. The worker
image copies that file.
