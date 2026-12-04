set shell := ["bash", "-eu", "-o", "pipefail", "-c"]

cluster_name := "duckdb-scale"
worker_image := "duckdb-worker:local"
airflow_image := "airflow-demo:local"

default:
    @just --list

# Create the kind cluster, load images, and start MinIO, the catalog, and Airflow.
up: cluster images manifests

# Delete the kind cluster.
down:
    #!/usr/bin/env bash
    set -euo pipefail
    cd "{{justfile_directory()}}"
    if kind get clusters | grep -qx "{{cluster_name}}"; then
      kind delete cluster --name "{{cluster_name}}"
    else
      echo "cluster {{cluster_name}} is not running"
    fi

# Generate the Iceberg trip table. rows defaults to 4_000_000 across 32 day partitions.
data rows="4000000":
    #!/usr/bin/env bash
    set -euo pipefail
    cd "{{justfile_directory()}}"
    rows="{{rows}}"
    # just 1.59 passes `rows=500000` through as the positional value.
    rows="${rows#rows=}"
    if [[ ! "$rows" =~ ^[0-9]+$ ]]; then
      echo "rows must be an integer" >&2
      exit 1
    fi
    kubectl config use-context "kind-{{cluster_name}}" >/dev/null
    kubectl -n lakehouse delete job generate-trips --ignore-not-found --wait=true
    sed "s/__DEMO_ROWS__/${rows}/g" k8s/generator-job.yaml | kubectl apply -f -
    kubectl -n lakehouse wait --for=condition=complete job/generate-trips --timeout=3600s
    kubectl -n lakehouse logs job/generate-trips

# Trigger duckdb_scale. Default is the fast laptop path: 2 workers, light query.
demo workers="2" query="light":
    #!/usr/bin/env bash
    set -euo pipefail
    cd "{{justfile_directory()}}"
    kubectl config use-context "kind-{{cluster_name}}" >/dev/null
    workers="{{workers}}"
    query="{{query}}"
    # just 1.59 passes `workers=2` through as the positional value.
    workers="${workers#workers=}"
    query="${query#query=}"
    python3 scripts/trigger_demo.py --workers "$workers" --query "$query"

# Run workers=1, 2, and 4 on the table already loaded. Light query.
bench:
    #!/usr/bin/env bash
    set -euo pipefail
    cd "{{justfile_directory()}}"
    kubectl config use-context "kind-{{cluster_name}}" >/dev/null
    python3 scripts/trigger_demo.py --bench --query light

# Sizes 4M, 20M, 50M, 100M x workers 1/2/4/8 x light/heavy, three times each.
bench-matrix:
    #!/usr/bin/env bash
    set -euo pipefail
    cd "{{justfile_directory()}}"
    kubectl config use-context "kind-{{cluster_name}}" >/dev/null
    python3 scripts/trigger_demo.py --matrix

# Ruff and the local unit tests. The DAG import test needs the extra venv.
lint:
    python3 -m ruff check .
    python3 -m ruff format --check .

cluster:
    #!/usr/bin/env bash
    set -euo pipefail
    cd "{{justfile_directory()}}"
    if ! kind get clusters | grep -qx "{{cluster_name}}"; then
      kind create cluster --config kind/cluster.yaml --name "{{cluster_name}}"
    fi
    kubectl config use-context "kind-{{cluster_name}}" >/dev/null
    kubectl cluster-info

images: cluster
    #!/usr/bin/env bash
    set -euo pipefail
    cd "{{justfile_directory()}}"
    docker build -t "{{worker_image}}" -f docker/worker/Dockerfile .
    docker build -t "{{airflow_image}}" -f docker/airflow/Dockerfile .
    kind load docker-image "{{worker_image}}" --name "{{cluster_name}}"
    kind load docker-image "{{airflow_image}}" --name "{{cluster_name}}"
    # kind 0.33 load uses `ctr images import --all-platforms`. That fails for a
    # single-arch slice of a multi-arch index (postgres, the Iceberg fixture, MinIO).
    load_image() {
      echo "loading $1 into kind"
      docker save "$1" | docker exec -i "{{cluster_name}}-control-plane" ctr --namespace=k8s.io images import -
    }
    load_image "postgres:16.16-alpine3.24"
    load_image "apache/iceberg-rest-fixture:1.10.1"
    minio_ref="cgr.dev/chainguard/minio@sha256:bd014394a80898e68c149f2311fdf8d5a2c2f3bb2c33b9327ae6d02b4b065ae1"
    docker tag "$minio_ref" minio:pinned
    load_image "minio:pinned"

manifests: images
    #!/usr/bin/env bash
    set -euo pipefail
    cd "{{justfile_directory()}}"
    kubectl apply -f k8s/namespace.yaml
    kubectl apply -f k8s/lakehouse.yaml
    kubectl apply -f k8s/airflow-rbac.yaml
    kubectl -n airflow create configmap airflow-dags \
      --from-file=airflow/dags/duckdb_scale_dag.py \
      --from-file=airflow/dags/planning.py \
      --from-file=airflow/dags/.airflowignore \
      --dry-run=client -o yaml | kubectl apply -f -
    checksum="$(find airflow/dags -type f -print0 | sort -z | xargs -0 sha256sum | sha256sum | awk '{print $1}')"
    sed "s/__DAGS_CHECKSUM__/${checksum}/" k8s/airflow.yaml | kubectl apply -f -
    kubectl -n lakehouse rollout status deployment/minio --timeout=180s
    kubectl -n lakehouse rollout status deployment/iceberg-rest --timeout=300s
    kubectl -n airflow rollout status deployment/postgres --timeout=180s
    kubectl -n airflow rollout status deployment/airflow --timeout=600s
    echo
    echo "Airflow UI:    http://127.0.0.1:8080   (open on this machine; simple-auth all-admins)"
    echo "Airflow Grid:  open the duckdb_scale DAG and the Grid tab"
    echo "MinIO console: http://127.0.0.1:9001   (minioadmin / minioadmin)"
    echo "MinIO API:     http://127.0.0.1:9000"
    echo
    echo "Watch the pods in another terminal:"
    echo "  kubectl get pods -A -w"
    echo
    echo "Next: just data && just demo workers=2"
