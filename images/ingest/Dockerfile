# Downloader / storage-init image. Build context: repository root.
FROM python:3.12-slim
RUN pip install --no-cache-dir boto3==1.40.* "psycopg[binary]==3.2.*"
WORKDIR /app
COPY ingestion/gharchive_ingest /app/gharchive_ingest
RUN useradd -u 10001 -m app && mkdir /work && chown app /work
USER app
ENTRYPOINT ["python", "-m", "gharchive_ingest"]
