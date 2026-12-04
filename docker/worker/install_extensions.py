"""Install DuckDB extensions into the image. A script file, not a Dockerfile heredoc.

The legacy Docker builder does not apply Dockerfile heredocs, so `RUN python - <<'PY'`
can succeed without running the install.
"""

import duckdb

con = duckdb.connect()
con.execute("INSTALL iceberg")
con.execute("LOAD iceberg")
con.execute("INSTALL httpfs")
con.execute("LOAD httpfs")
con.execute(
    "COPY (SELECT 1 AS payment_type) TO '/tmp/smoke.parquet' (FORMAT PARQUET, OVERWRITE_OR_IGNORE)"
)
con.execute(
    "COPY (SELECT 2 AS payment_type) TO '/tmp/smoke.parquet' (FORMAT PARQUET, OVERWRITE_OR_IGNORE)"
)
print(duckdb.__version__)
