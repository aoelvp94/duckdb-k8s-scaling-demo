# One image for the data generator and the DuckDB map/reduce pods.
# Built on the host (Apple Silicon or Intel) and loaded into kind, so the
# architecture matches the laptop. Third-party images are multi-arch.
FROM python:3.12.16-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    HOME=/home/worker \
    PYTHONPATH=/opt/worker \
    DUCKDB_EXTENSION_DIRECTORY=/home/worker/.duckdb/extensions

RUN useradd --create-home --uid 1000 --shell /usr/sbin/nologin worker

COPY docker/worker/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

WORKDIR /opt/worker
RUN mkdir -p /home/worker/.duckdb/extensions \
    && chown -R worker:worker /opt/worker /home/worker

USER worker

# Cache the iceberg and httpfs extensions in the image so pods do not download
# them from extensions.duckdb.org at runtime. This layer stays cached when the
# Python sources change. A script file is required: the legacy builder drops
# Dockerfile heredocs.
COPY --chown=worker:worker docker/worker/install_extensions.py /tmp/install_extensions.py
RUN python /tmp/install_extensions.py

COPY --chown=worker:worker demo/ /opt/worker/
COPY --chown=worker:worker airflow/dags/planning.py /opt/worker/planning.py

ENTRYPOINT ["python"]
