FROM python:3.12-slim-bookworm

RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Airflow lives in its own environment so its libraries do not clash with the pipeline's
RUN python -m venv /opt/airflow-venv && /opt/airflow-venv/bin/pip install --no-cache-dir \
    "apache-airflow==3.2.2" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.2.2/constraints-3.12.txt"

# Download the Java libraries while building, so runs do not need to fetch them
COPY jobs/__init__.py jobs/common.py jobs/
COPY docker/fetch_jars.py docker/
RUN PYTHONPATH=/app python docker/fetch_jars.py

COPY . .
ENV PYTHONPATH=/app PYTHONUNBUFFERED=1
CMD ["python", "-m", "jobs.orchestrate"]
