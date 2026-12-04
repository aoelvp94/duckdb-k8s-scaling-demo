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

Eight day partitions of synthetic taxi-like trips live in one Iceberg table.
`just demo workers=4` asks Airflow to run four map pods at the same time.
Each pod attaches the REST catalog, filters its days, and writes a Parquet
aggregate to MinIO. The reduce pod sums those files, writes
`s3://warehouse/results/<run-id>/summary.parquet`, and overwrites the small
Iceberg table `demo.trip_summary`.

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

Give Docker **4 CPUs and 8 GB of memory**. **10 GB** is more comfortable when
four map pods are up with Airflow. Colima:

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
just data                  # 4,000,000 rows, 8 day partitions
just demo workers=2
just bench                 # workers 1, then 2, then 4
just down
```

`just data rows=500000` builds a smaller table. The partition count stays 8,
so each map pod still owns at least one day. `workers` must be 1, 2, 4, or 8.

MinIO console: <http://127.0.0.1:9001> (`minioadmin` / `minioadmin`).
These passwords are for the local demo only.

## How to read the results

`just demo` prints two clocks, both taken from the Airflow task instances:

- **map wall** is the last map pod finish minus the first map pod start. The
  pods overlap, so this is the parallel phase, including scheduling and
  container start.
- **total** is the reduce pod finish minus that same first map start.

Each map pod also prints `MAP_RESULT` with `query_seconds` (DuckDB only) and
`trips`. The reduce pod prints `REDUCE_RESULT`. `checksum_ok` is true when the
sum of the partials equals the row count the generator recorded in
`s3://warehouse/demo/_meta.json`.

`just bench` prints the same numbers as a markdown table and a speedup of the
map wall against the one-worker run. On one machine that speedup should be
read with the caveats below.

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
- Day-partition pruning depends on the DuckDB Iceberg extension. `query_seconds`
  in the map logs is the place to see whether a worker did less work than a
  one-worker run. The wall clock still includes pod startup.
- `just bench` runs the three shapes one after another, so the machine is warm
  for the later runs.

## Measured results

These numbers are from one `just bench` on the machine that verified this
repository (2026-12-04). They are not a Mac. Replace the table when you run
the bench on your own laptop.

| | |
| --- | --- |
| Hardware | Linux x86_64, KVM guest, Intel Xeon, 4 vCPU, 15.6 GiB RAM |
| Rows | 4,000,000 |
| Partitions | 8 days, `2024-01-01` through `2024-01-08` |
| Checksum | `checksum_ok: true` on all three runs (4,000,000 trips) |

| workers | map wall (s) | total (s) | map speedup vs 1 |
| ---: | ---: | ---: | ---: |
| 1 | 5.8 | 11.9 | 1.00x |
| 2 | 5.7 | 11.7 | 1.02x |
| 4 | 6.1 | 12.7 | 0.95x |

The wall clock barely moves. Each reduce pod reported about 0.4s of DuckDB
work, so most of the 6s map wall is pod scheduling and startup on one shared
CPU. That is the result the caveats section describes.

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
