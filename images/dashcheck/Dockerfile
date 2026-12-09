# Headless browser used to verify the dashboards.
FROM python:3.12-slim
RUN pip install --no-cache-dir playwright==1.55.0 && playwright install --with-deps chromium \
    && rm -rf /var/lib/apt/lists/*
COPY scripts/dashboard_check.py /opt/dashboard_check.py
CMD ["python", "-I", "/opt/dashboard_check.py"]
