FROM apache/airflow:2.10.5-python3.11

# Java 17 runtime required by PySpark
USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl \
    && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

USER airflow
# Pin apache-airflow so pip never upgrades or downgrades the base Airflow installation
RUN pip install --no-cache-dir "apache-airflow==2.10.5" \
    "pyspark==3.5.3" "pydantic-settings>=2.2" "requests>=2.31" "pytest>=8" "ruff>=0.6" "jupyterlab>=4"

RUN pip install --no-cache-dir "h3>=4.1,<5"

# Install dbt-duckdb in an isolated virtualenv to avoid dependency conflicts with Airflow
RUN python -m venv /home/airflow/dbt-venv \
    && /home/airflow/dbt-venv/bin/pip install --no-cache-dir "dbt-duckdb>=1.8,<1.10" \
    && ln -s /home/airflow/dbt-venv/bin/dbt /home/airflow/.local/bin/dbt

# Pre-create Spark Ivy cache and download directories so named volumes inherit airflow ownership
RUN mkdir -p /home/airflow/.ivy2 /opt/airflow/data/gbif /opt/airflow/data/iucn

ENV PYTHONPATH=/opt/airflow/src
