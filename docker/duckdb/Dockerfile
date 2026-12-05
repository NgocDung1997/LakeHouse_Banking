# DuckDB demo image (ADR-021): plain Python + DuckDB, used ONLY by jobs/demo/duckdb_ingest.py to load the small demo
# CSV seed (init-data/demo_duckdb/) into bronze.demo.* through the bronze Iceberg REST catalog.
# Separate image because the Spark images run Python 3.8, too old for current DuckDB releases.
FROM python:3.12-slim

ARG DUCKDB_VERSION=1.4.2
RUN pip install --no-cache-dir "duckdb==${DUCKDB_VERSION}" \
 && python -c "import duckdb; c = duckdb.connect(); [c.install_extension(e) for e in ('iceberg', 'httpfs', 'avro')]"

WORKDIR /home/demo
