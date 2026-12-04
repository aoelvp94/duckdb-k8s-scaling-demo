# Airflow 3.4 plus the Kubernetes provider pinned by the 3.4.0 constraints file.
# The provider is not in the default image; KubernetesPodOperator needs it.
FROM apache/airflow:3.4.0-python3.12

ARG AIRFLOW_CONSTRAINTS=https://raw.githubusercontent.com/apache/airflow/constraints-3.4.0/constraints-3.12.txt
ARG K8S_PROVIDER_VERSION=10.25.0

USER airflow
RUN pip install --no-cache-dir \
    "apache-airflow-providers-cncf-kubernetes==${K8S_PROVIDER_VERSION}" \
    --constraint "${AIRFLOW_CONSTRAINTS}"
