# Superset with the two database drivers the platform needs (the official image ships without drivers).
FROM apache/superset:6.1.0
USER root
RUN uv pip install --no-cache --python /app/.venv/bin/python psycopg2-binary==2.9.10 trino==0.340.0
USER superset
