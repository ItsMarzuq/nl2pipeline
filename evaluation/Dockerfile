# syntax=docker/dockerfile:1
FROM python:3.11-slim-bookworm

ENV DEBIAN_FRONTEND=noninteractive
WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    g++ \
    python3-venv \
    openjdk-17-jre-headless \
 && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

RUN python -m venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"

RUN pip install --no-cache-dir --upgrade pip setuptools wheel

# Backend requirements give us the same pyspark/cassandra-driver/ruff
# versions the exec-check scripts port their logic from (backend/validation/
# harness.py); evaluation requirements add the reporting/analysis stack.
COPY backend/requirements.txt /tmp/backend-requirements.txt
COPY evaluation/requirements.txt /tmp/evaluation-requirements.txt
RUN --mount=type=cache,target=/root/.cache/pip \
    pip install -r /tmp/backend-requirements.txt -r /tmp/evaluation-requirements.txt

# Pre-download Spark packages so spark_exec_check.py needs no network at runtime
RUN echo "" > /tmp/dummy.py && \
    spark-submit \
        --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,com.datastax.spark:spark-cassandra-connector_2.12:3.4.1 \
        --conf spark.jars.ivy=/opt/spark-jars \
        /tmp/dummy.py || true

CMD ["python", "run_all.py"]
